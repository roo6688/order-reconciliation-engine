"""Test helpers: deterministic clock, payload factory, crash-state seeding."""

from datetime import datetime, timedelta
from typing import Any

from app import repository as repo
from app.container import Container
from app.ingestion import ingest_order_event
from app.models import OrderWebhook
from app.state_machine import OrderState

BASE_DELAY = 0.1
STUCK_THRESHOLD_SECONDS = 600


class FakeClock:
    """Deterministic, manually advanced UTC clock."""

    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs: float) -> None:
        self.now += timedelta(**kwargs)


def make_event(**overrides: Any) -> dict[str, Any]:
    """A valid, paid order webhook payload."""
    order_id = overrides.pop("order_id", "ord-1001")
    payload: dict[str, Any] = {
        "event_id": f"evt-{order_id}",
        "order_id": order_id,
        "financial_status": "paid",
        "currency": "USD",
        "total_cents": 4598,
        "payment_reference": f"pi_{order_id}",
        "line_items": [
            {"sku": "SKU-TEE-BLK-M", "quantity": 2, "unit_price_cents": 1999},
            {"sku": "SKU-STICKER", "quantity": 1, "unit_price_cents": 600},
        ],
    }
    payload.update(overrides)
    return payload


_PATH_TO: dict[OrderState, list[OrderState]] = {
    OrderState.RECEIVED: [],
    OrderState.PAYMENT_VERIFIED: [OrderState.PAYMENT_VERIFIED],
    OrderState.SYNCING_ERP: [OrderState.PAYMENT_VERIFIED, OrderState.SYNCING_ERP],
    OrderState.FAILED_RETRYING: [
        OrderState.PAYMENT_VERIFIED,
        OrderState.SYNCING_ERP,
        OrderState.FAILED_RETRYING,
    ],
}


def seed_order(container: Container, state: OrderState, **overrides: Any) -> str:
    """Insert an order and walk it to ``state`` without calling the worker.

    Simulates a process that crashed part-way through the pipeline.
    """
    event = OrderWebhook.model_validate(make_event(**overrides))
    ingest_order_event(
        container.db, event, idempotency_key=event.event_id, clock=container.clock
    )
    with container.db.transaction() as conn:
        for target in _PATH_TO[state]:
            repo.transition(conn, event.order_id, target, reason="seed", now=container.clock())
    return event.order_id


def get_state(container: Container, order_id: str) -> OrderState:
    with container.db.connection() as conn:
        return repo.require_order(conn, order_id).state
