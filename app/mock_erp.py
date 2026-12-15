"""In-process stand-in for an ERP / fulfillment API.

Behaves like the real thing in the ways that matter for reliability testing:

* ``create_order`` is **idempotent on ``external_order_id``** (a resend returns the
  existing record), which is what makes client-side retries safe.
* Faults can be scripted per order: ``UNAVAILABLE`` (HTTP 503 before any write),
  ``TIMEOUT`` (no response, nothing written) and ``TIMEOUT_AFTER_COMMIT`` (the write
  landed but the response was lost: the nastiest real-world case).
* Unknown SKUs are rejected with a permanent HTTP 422.
"""

import threading
import time
from collections import defaultdict, deque
from collections.abc import Callable, Iterable
from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class ERPError(Exception):
    """Base class for ERP call failures."""

    def __init__(self, message: str, *, status_code: int | None) -> None:
        self.status_code = status_code
        super().__init__(message)


class ERPTransientError(ERPError):
    """Retryable failure: 503, timeout, connection reset."""


class ERPPermanentError(ERPError):
    """Non-retryable failure: the request itself is invalid (e.g. HTTP 422)."""


class Fault(StrEnum):
    """Scriptable failure modes, consumed one per ``create_order`` call."""

    UNAVAILABLE = "unavailable"
    TIMEOUT = "timeout"
    TIMEOUT_AFTER_COMMIT = "timeout_after_commit"


class ERPOrderLine(BaseModel):
    model_config = ConfigDict(frozen=True)

    sku: str
    quantity: int
    unit_price_cents: int


class ERPOrderRequest(BaseModel):
    model_config = ConfigDict(frozen=True)

    external_order_id: str
    currency: str
    total_cents: int
    lines: tuple[ERPOrderLine, ...]


class ERPRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    erp_reference: str
    external_order_id: str
    currency: str
    total_cents: int
    lines: tuple[ERPOrderLine, ...]


class MockERP:
    """Thread-safe fake ERP with deterministic, scriptable failures."""

    def __init__(
        self,
        *,
        invalid_skus: Iterable[str] = (),
        latency_seconds: float = 0.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.invalid_skus: set[str] = set(invalid_skus)
        self.latency_seconds = latency_seconds
        self._sleep = sleep
        self._lock = threading.Lock()
        self._records: dict[str, ERPRecord] = {}
        self._faults: defaultdict[str, deque[Fault]] = defaultdict(deque)
        self._sequence = 0
        self.create_calls = 0

    # --- test / simulation controls ---------------------------------------------------

    def inject_faults(self, external_order_id: str, *faults: Fault) -> None:
        """Queue faults for the next calls concerning ``external_order_id``."""
        with self._lock:
            self._faults[external_order_id].extend(faults)

    def delete_order(self, external_order_id: str) -> None:
        """Simulate silent data loss on the ERP side."""
        with self._lock:
            self._records.pop(external_order_id, None)

    def set_total_cents(self, external_order_id: str, total_cents: int) -> None:
        """Simulate an out-of-band edit in the ERP (amount drift)."""
        with self._lock:
            record = self._records[external_order_id]
            self._records[external_order_id] = record.model_copy(
                update={"total_cents": total_cents}
            )

    # --- API surface ------------------------------------------------------------------

    def create_order(self, request: ERPOrderRequest) -> ERPRecord:
        """Create (or return the existing) ERP order for ``request.external_order_id``."""
        with self._lock:
            self.create_calls += 1
            queue = self._faults.get(request.external_order_id)
            fault = queue.popleft() if queue else None

        if self.latency_seconds:
            self._sleep(self.latency_seconds)
        if fault is Fault.UNAVAILABLE:
            raise ERPTransientError("503 Service Unavailable", status_code=503)
        if fault is Fault.TIMEOUT:
            raise ERPTransientError("ERP request timed out", status_code=None)

        unknown = sorted({line.sku for line in request.lines} & self.invalid_skus)
        if unknown:
            raise ERPPermanentError(
                f"422 Unprocessable Entity: unknown SKU(s) {', '.join(unknown)}",
                status_code=422,
            )

        with self._lock:
            record = self._records.get(request.external_order_id)
            if record is None:
                self._sequence += 1
                record = ERPRecord(
                    erp_reference=f"ERP-{self._sequence:06d}",
                    external_order_id=request.external_order_id,
                    currency=request.currency,
                    total_cents=request.total_cents,
                    lines=request.lines,
                )
                self._records[request.external_order_id] = record

        if fault is Fault.TIMEOUT_AFTER_COMMIT:
            raise ERPTransientError("ERP timed out after committing the write", status_code=None)
        return record

    def get_order(self, external_order_id: str) -> ERPRecord | None:
        with self._lock:
            return self._records.get(external_order_id)

    def snapshot(self) -> dict[str, ERPRecord]:
        """Point-in-time export of all ERP orders, keyed by external order id."""
        with self._lock:
            return dict(self._records)
