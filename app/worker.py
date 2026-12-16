"""Order processing: payment verification, ERP sync, retries with backoff, DLQ.

Each state change runs in its own short transaction; no database lock is ever held
across a network call or a backoff sleep. The ``PAYMENT_VERIFIED/FAILED_RETRYING ->
SYNCING_ERP`` transition is a compare-and-set, so two workers racing on the same
order cannot both sync it: the loser gets :class:`StaleStateError` and backs off.
"""

import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal, Protocol

from app import repository as repo
from app.clock import Clock, utc_now
from app.db import Database
from app.mock_erp import ERPOrderLine, ERPOrderRequest, ERPPermanentError, ERPRecord
from app.repository import OrderRecord, StaleStateError
from app.state_machine import OrderState

logger = logging.getLogger(__name__)


class ERPClient(Protocol):
    def create_order(self, request: ERPOrderRequest) -> ERPRecord: ...
    def get_order(self, external_order_id: str) -> ERPRecord | None: ...
    def snapshot(self) -> dict[str, ERPRecord]: ...


class PaymentGateway(Protocol):
    def verify_payment(self, payment_reference: str | None, amount_cents: int) -> bool: ...


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Exponential backoff: ``base * multiplier**(n-1)`` capped at ``max_delay``.

    ``max_retries`` counts *retries*, so an order gets ``max_retries + 1`` attempts.
    With ``jitter=True`` the delay is drawn uniformly from ``[0, computed]`` ("full
    jitter") to avoid synchronized retry storms after an outage.
    """

    max_retries: int = 3
    base_delay: float = 0.5
    max_delay: float = 8.0
    multiplier: float = 2.0
    jitter: bool = False
    uniform: Callable[[float, float], float] = field(
        default=random.uniform, compare=False, repr=False
    )

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if self.base_delay < 0 or self.max_delay < 0:
            raise ValueError("delays must be >= 0")
        if self.multiplier < 1:
            raise ValueError("multiplier must be >= 1")

    def delay_for(self, retry_number: int) -> float:
        """Delay before retry ``retry_number`` (1-based)."""
        if retry_number < 1:
            raise ValueError("retry_number is 1-based")
        delay = min(self.max_delay, self.base_delay * self.multiplier ** (retry_number - 1))
        return self.uniform(0.0, delay) if self.jitter else delay


def build_erp_request(order: OrderRecord) -> ERPOrderRequest:
    """Map a storefront order onto the ERP's create-order contract."""
    return ERPOrderRequest(
        external_order_id=order.order_id,
        currency=order.currency,
        total_cents=order.total_cents,
        lines=tuple(
            ERPOrderLine(sku=i.sku, quantity=i.quantity, unit_price_cents=i.unit_price_cents)
            for i in order.line_items
        ),
    )


def _payment_terms(order: OrderRecord) -> tuple[str, str | None, int]:
    """The fields a payment verification vouches for."""
    return order.financial_status, order.payment_reference, order.total_cents


def _describe(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


class OrderWorker:
    """Drives a single order from ``RECEIVED`` to ``SYNCED`` or ``DEAD_LETTER``."""

    def __init__(
        self,
        db: Database,
        erp: ERPClient,
        payments: PaymentGateway,
        *,
        policy: RetryPolicy | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Clock = utc_now,
    ) -> None:
        self.db = db
        self.erp = erp
        self.payments = payments
        self.policy = policy or RetryPolicy()
        self._sleep = sleep
        self._clock = clock

    # --- public API -------------------------------------------------------------------

    def process_order(self, order_id: str) -> OrderState:
        """Advance an order as far as it can go and return its resulting state.

        Safe to call repeatedly or concurrently: orders already being synced by another
        worker, or already terminal, are left alone.
        """
        try:
            return self._process(order_id)
        except StaleStateError as exc:
            logger.info("order %s moved concurrently (%s); yielding", order_id, exc)
            return exc.actual

    def reset_for_resync(self, order_id: str, *, expected: OrderState, reason: str) -> OrderRecord:
        """Manual reset out of a terminal state back to ``PAYMENT_VERIFIED``.

        Clears the retry budget and resolves open dead letters in the same transaction.
        """
        now = self._clock()
        with self.db.transaction() as conn:
            order = repo.transition(
                conn,
                order_id,
                OrderState.PAYMENT_VERIFIED,
                reason=reason,
                now=now,
                expected=expected,
                manual_reset=True,
                sync_attempts=0,
                last_error=None,
            )
            repo.resolve_dead_letters(conn, order_id, now)
        logger.warning("order %s manually reset from %s: %s", order_id, expected, reason)
        return order

    # --- internals --------------------------------------------------------------------

    def _load(self, order_id: str) -> OrderRecord:
        with self.db.connection() as conn:
            return repo.require_order(conn, order_id)

    def _transition(
        self, order_id: str, target: OrderState, *, expected: OrderState, reason: str, **changes
    ) -> OrderRecord:
        with self.db.transaction() as conn:
            return repo.transition(
                conn,
                order_id,
                target,
                reason=reason,
                now=self._clock(),
                expected=expected,
                **changes,
            )

    def _process(self, order_id: str) -> OrderState:
        order = self._load(order_id)

        if order.state is OrderState.RECEIVED:
            if order.financial_status != "paid":
                logger.info("order %s awaiting payment; not processing", order_id)
                return order.state
            if not self.payments.verify_payment(order.payment_reference, order.total_cents):
                with self.db.transaction() as conn:
                    repo.record_error(conn, order_id, "payment verification failed", self._clock())
                logger.warning("order %s failed payment verification", order_id)
                return order.state
            with self.db.transaction() as conn:
                # The provider call ran outside any transaction, so a newer webhook may have
                # changed the order meanwhile. Only advance if we verified what is stored now;
                # otherwise the newer event has scheduled its own processing run.
                current = repo.require_order(conn, order_id)
                if _payment_terms(current) != _payment_terms(order):
                    logger.info("order %s changed during payment verification; yielding", order_id)
                    return current.state
                order = repo.transition(
                    conn,
                    order_id,
                    OrderState.PAYMENT_VERIFIED,
                    reason=f"payment {order.payment_reference} verified for {order.total_cents}c",
                    now=self._clock(),
                    expected=OrderState.RECEIVED,
                )

        if order.state in (OrderState.PAYMENT_VERIFIED, OrderState.FAILED_RETRYING):
            return self._sync_with_retries(order)

        logger.debug("order %s in %s; nothing to do", order_id, order.state)
        return order.state

    def _sync_with_retries(self, order: OrderRecord) -> OrderState:
        request = build_erp_request(order)
        state = order.state
        attempts = order.sync_attempts

        while True:
            attempts += 1
            self._transition(
                order.order_id,
                OrderState.SYNCING_ERP,
                expected=state,
                reason=f"ERP sync attempt {attempts}",
                sync_attempts=attempts,
            )
            try:
                record = self.erp.create_order(request)
            except ERPPermanentError as exc:
                self._dead_letter(order.order_id, "permanent", exc, attempts, request)
                return OrderState.DEAD_LETTER
            except Exception as exc:  # unknown errors are treated as transient (see README)
                retries_used = attempts - 1
                if retries_used >= self.policy.max_retries:
                    self._dead_letter(order.order_id, "transient", exc, attempts, request)
                    return OrderState.DEAD_LETTER
                delay = self.policy.delay_for(retries_used + 1)
                self._transition(
                    order.order_id,
                    OrderState.FAILED_RETRYING,
                    expected=OrderState.SYNCING_ERP,
                    reason=f"transient ERP failure ({_describe(exc)}); retry in {delay:.3f}s",
                    last_error=_describe(exc),
                )
                state = OrderState.FAILED_RETRYING
                self._sleep(delay)
                continue

            self._transition(
                order.order_id,
                OrderState.SYNCED,
                expected=OrderState.SYNCING_ERP,
                reason=f"ERP acknowledged as {record.erp_reference}",
                erp_reference=record.erp_reference,
                last_error=None,
            )
            return OrderState.SYNCED

    def _dead_letter(
        self,
        order_id: str,
        kind: Literal["transient", "permanent"],
        exc: Exception,
        attempts: int,
        request: ERPOrderRequest,
    ) -> None:
        status_code = getattr(exc, "status_code", None)
        context = {
            "error_type": type(exc).__name__,
            "status_code": status_code,
            "attempts": attempts,
            "max_retries": self.policy.max_retries,
            "erp_request": request.model_dump(mode="json"),
        }
        now = self._clock()
        with self.db.transaction() as conn:
            repo.transition(
                conn,
                order_id,
                OrderState.DEAD_LETTER,
                reason=f"{kind} failure after {attempts} attempt(s): {_describe(exc)}",
                now=now,
                expected=OrderState.SYNCING_ERP,
                last_error=_describe(exc),
            )
            repo.insert_dead_letter(
                conn,
                order_id=order_id,
                error_kind=kind,
                error_code=str(status_code) if status_code is not None else None,
                error_message=str(exc),
                attempts=attempts,
                context=context,
                now=now,
            )
        logger.error("order %s dead-lettered (%s): %s", order_id, kind, exc)
