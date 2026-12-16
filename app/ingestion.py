"""Idempotent ingestion of storefront order webhooks.

The idempotency key, the order write and the audit row are committed in a single
transaction, so there is no window in which an order exists without its key (which
would let a retry create side effects twice) or a key exists without its order
(which would make a retry silently drop the event).
"""

import hashlib
import json
from dataclasses import dataclass

from app import repository as repo
from app.clock import Clock
from app.db import Database
from app.models import OrderWebhook
from app.repository import OrderRecord
from app.state_machine import OrderState


class IdempotencyConflictError(Exception):
    """The idempotency key was reused with a different payload."""


@dataclass(frozen=True, slots=True)
class IngestResult:
    order: OrderRecord
    duplicate: bool
    should_process: bool


def request_fingerprint(event: OrderWebhook) -> str:
    """Stable SHA-256 of the validated payload, used to detect key reuse."""
    canonical = json.dumps(event.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def ingest_order_event(
    db: Database, event: OrderWebhook, *, idempotency_key: str, clock: Clock
) -> IngestResult:
    """Record a webhook exactly once and report whether downstream processing should run.

    * Known key or event id, same payload -> ``duplicate=True``; nothing is written.
    * Known key or event id, different payload -> :class:`IdempotencyConflictError`.
    * New order -> inserted in ``RECEIVED``.
    * New event for an order still in ``RECEIVED`` -> fields refreshed (e.g. pending -> paid),
      unless it is an out-of-order ``pending`` event arriving after ``paid``.
    * New event for an order already past ``RECEIVED`` -> acknowledged, order untouched.

    Processing is only scheduled when this event actually changed the order, so a stale
    or no-op event never re-triggers payment verification.
    """
    fingerprint = request_fingerprint(event)
    now = clock()
    with db.transaction() as conn:
        prior = repo.find_idempotency_record(conn, idempotency_key, event.event_id)
        if prior is not None:
            if prior.request_hash != fingerprint:
                raise IdempotencyConflictError(
                    f"Idempotency key {idempotency_key!r} / event {event.event_id!r} "
                    "was already used with a different payload"
                )
            existing = repo.require_order(conn, prior.order_id)
            return IngestResult(order=existing, duplicate=True, should_process=False)

        applied = True
        current = repo.get_order(conn, event.order_id)
        if current is None:
            order = repo.insert_order(conn, event, now)
        elif current.state is OrderState.RECEIVED and not _is_payment_regression(current, event):
            order = repo.apply_event_to_received_order(conn, event, now)
        else:
            order, applied = current, False

        repo.insert_idempotency_record(
            conn,
            idempotency_key=idempotency_key,
            event_id=event.event_id,
            order_id=order.order_id,
            request_hash=fingerprint,
            now=now,
        )

    should_process = (
        applied and order.state is OrderState.RECEIVED and order.financial_status == "paid"
    )
    return IngestResult(order=order, duplicate=False, should_process=should_process)


def _is_payment_regression(order: OrderRecord, event: OrderWebhook) -> bool:
    """True for a late ``pending`` event after ``paid`` (providers don't guarantee order)."""
    return order.financial_status == "paid" and event.financial_status == "pending"
