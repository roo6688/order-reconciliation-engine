"""Idempotent webhook ingestion, end to end through the HTTP API."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import repository as repo
from app.clock import utc_now
from app.container import Container
from app.db import Database
from app.ingestion import ingest_order_event
from app.mock_erp import MockERP
from app.mock_payments import MockPaymentGateway
from app.models import OrderWebhook
from app.state_machine import OrderState
from tests.helpers import make_event


def _count(container: Container, table: str) -> int:
    with container.db.connection() as conn:
        return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_new_order_is_accepted_and_synced(client: TestClient, erp: MockERP) -> None:
    response = client.post(
        "/webhooks/orders", json=make_event(), headers={"X-Idempotency-Key": "key-1"}
    )

    assert response.status_code == 202
    body = response.json()
    assert body["duplicate"] is False
    assert body["order"]["state"] == "RECEIVED"  # processing happens after the response

    order = client.get("/orders/ord-1001").json()
    assert order["state"] == "SYNCED"
    assert order["erp_reference"] == erp.get_order("ord-1001").erp_reference

    audit = client.get("/orders/ord-1001/audit").json()
    assert [(a["previous_state"], a["new_state"]) for a in audit] == [
        (None, "RECEIVED"),
        ("RECEIVED", "PAYMENT_VERIFIED"),
        ("PAYMENT_VERIFIED", "SYNCING_ERP"),
        ("SYNCING_ERP", "SYNCED"),
    ]


def test_duplicate_delivery_returns_200_without_side_effects(
    client: TestClient, container: Container, erp: MockERP, payments: MockPaymentGateway
) -> None:
    headers = {"X-Idempotency-Key": "key-dup"}
    first = client.post("/webhooks/orders", json=make_event(), headers=headers)
    second = client.post("/webhooks/orders", json=make_event(), headers=headers)
    third = client.post("/webhooks/orders", json=make_event(), headers=headers)

    assert first.status_code == 202
    assert second.status_code == third.status_code == 200
    assert second.json()["duplicate"] is True
    assert second.json()["order"]["state"] == "SYNCED"  # current state, not stale snapshot

    assert len(payments.calls) == 1
    assert erp.create_calls == 1
    assert _count(container, "orders") == 1
    assert _count(container, "idempotency_keys") == 1
    assert _count(container, "audit_logs") == 4


def test_retry_without_header_is_deduplicated_by_event_id(client: TestClient, erp: MockERP) -> None:
    client.post("/webhooks/orders", json=make_event(), headers={"X-Idempotency-Key": "key-a"})
    retry = client.post("/webhooks/orders", json=make_event())

    assert retry.status_code == 200
    assert retry.json()["duplicate"] is True
    assert erp.create_calls == 1


def test_reused_key_with_different_payload_is_rejected(
    client: TestClient, container: Container
) -> None:
    headers = {"X-Idempotency-Key": "key-reuse"}
    client.post("/webhooks/orders", json=make_event(), headers=headers)
    response = client.post(
        "/webhooks/orders",
        json=make_event(order_id="ord-2002", event_id="evt-other"),
        headers=headers,
    )

    assert response.status_code == 409
    assert _count(container, "orders") == 1


@pytest.mark.parametrize("total", [45.98, 4598.0, "4598"])
def test_non_integer_money_is_rejected(
    client: TestClient, container: Container, total: object
) -> None:
    response = client.post("/webhooks/orders", json=make_event(total_cents=total))

    assert response.status_code == 422
    assert _count(container, "orders") == 0


def test_paid_event_requires_payment_reference(client: TestClient) -> None:
    response = client.post("/webhooks/orders", json=make_event(payment_reference=None))
    assert response.status_code == 422


def test_pending_order_waits_for_paid_event(
    client: TestClient, erp: MockERP, payments: MockPaymentGateway
) -> None:
    pending = make_event(event_id="evt-created", financial_status="pending")
    assert client.post("/webhooks/orders", json=pending).status_code == 202
    assert client.get("/orders/ord-1001").json()["state"] == "RECEIVED"
    assert erp.create_calls == 0
    assert payments.calls == []

    paid = make_event(event_id="evt-paid")
    assert client.post("/webhooks/orders", json=paid).status_code == 202
    assert client.get("/orders/ord-1001").json()["state"] == "SYNCED"
    assert erp.create_calls == 1


def test_late_event_for_synced_order_is_acknowledged_but_inert(
    client: TestClient, erp: MockERP
) -> None:
    client.post("/webhooks/orders", json=make_event())
    late = client.post("/webhooks/orders", json=make_event(event_id="evt-late", total_cents=1))

    assert late.status_code == 202
    assert late.json()["order"]["total_cents"] == 4598
    assert erp.create_calls == 1


def test_out_of_order_pending_event_does_not_downgrade_paid_order(
    container: Container,
) -> None:
    """Providers don't guarantee ordering: a late "pending" must not undo "paid"."""
    paid = OrderWebhook.model_validate(make_event(event_id="evt-paid"))
    stale = OrderWebhook.model_validate(
        make_event(event_id="evt-created", financial_status="pending", payment_reference=None)
    )
    ingest_order_event(container.db, paid, idempotency_key="evt-paid", clock=container.clock)
    result = ingest_order_event(
        container.db, stale, idempotency_key="evt-created", clock=container.clock
    )

    assert result.duplicate is False
    assert result.should_process is False
    assert result.order.financial_status == "paid"
    assert result.order.payment_reference == "pi_ord-1001"


def test_unknown_payload_fields_are_tolerated(client: TestClient) -> None:
    payload = make_event(source_name="web")
    payload["line_items"][0] |= {"title": "Black tee", "variant_id": 42}
    assert client.post("/webhooks/orders", json=payload).status_code == 202


def test_declined_payment_keeps_order_received(client: TestClient, erp: MockERP) -> None:
    client.post("/webhooks/orders", json=make_event(payment_reference="pi_declined"))

    order = client.get("/orders/ord-1001").json()
    assert order["state"] == "RECEIVED"
    assert order["last_error"] == "payment verification failed"
    assert erp.create_calls == 0


def test_idempotency_key_and_order_commit_atomically(
    container: Container, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failure after the order insert must roll back the key too (and vice versa)."""

    def boom(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("disk full")

    monkeypatch.setattr(repo, "insert_idempotency_record", boom)
    event = OrderWebhook.model_validate(make_event())
    with pytest.raises(RuntimeError, match="disk full"):
        ingest_order_event(container.db, event, idempotency_key="k", clock=container.clock)

    assert _count(container, "orders") == 0
    assert _count(container, "audit_logs") == 0
    assert _count(container, "idempotency_keys") == 0


def test_concurrent_duplicate_deliveries_create_exactly_one_order(tmp_path: Path) -> None:
    """Separate connections on one file DB: BEGIN IMMEDIATE + busy_timeout serialize them."""
    path = str(tmp_path / "concurrency.db")
    databases = [Database(path) for _ in range(4)]
    event = OrderWebhook.model_validate(make_event())

    def deliver(i: int) -> bool:
        db = databases[i % len(databases)]
        return ingest_order_event(db, event, idempotency_key="same", clock=utc_now).duplicate

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            duplicates = list(pool.map(deliver, range(16)))

        assert duplicates.count(False) == 1
        assert duplicates.count(True) == 15
        with databases[0].connection() as conn:
            assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM idempotency_keys").fetchone()[0] == 1
            assert repo.require_order(conn, "ord-1001").state is OrderState.RECEIVED
    finally:
        for db in databases:
            db.close()


def test_unknown_order_returns_404(client: TestClient) -> None:
    assert client.get("/orders/nope").status_code == 404
    assert client.get("/orders/nope/audit").status_code == 404
