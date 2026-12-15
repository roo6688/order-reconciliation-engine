"""Reconciliation: detect MISSING_IN_ERP, AMOUNT_MISMATCH, STUCK_IN_TRANSIT; safe requeue."""

from fastapi.testclient import TestClient

from app import repository as repo
from app.container import Container
from app.mock_erp import Fault, MockERP
from app.models import AnomalyType
from app.state_machine import OrderState
from tests.helpers import STUCK_THRESHOLD_SECONDS, FakeClock, get_state, make_event, seed_order


def _synced(container: Container, order_id: str = "ord-1001", **overrides: object) -> str:
    seed_order(container, OrderState.RECEIVED, order_id=order_id, **overrides)
    assert container.worker.process_order(order_id) is OrderState.SYNCED
    return order_id


def test_clean_run_reports_no_anomalies(container: Container) -> None:
    _synced(container, "ord-1")
    _synced(container, "ord-2")

    report = container.reconciler.run()

    assert report.orders_checked == 2
    assert report.anomalies == []
    assert set(report.anomaly_counts.values()) == {0}


def test_missing_in_erp_is_detected_and_safely_requeued(
    container: Container, erp: MockERP
) -> None:
    order_id = _synced(container)
    erp.delete_order(order_id)  # silent drift on the ERP side

    report = container.reconciler.run()
    [anomaly] = report.anomalies
    assert anomaly.type is AnomalyType.MISSING_IN_ERP
    assert anomaly.local_state is OrderState.SYNCED
    assert anomaly.requeue_safe and not anomaly.requeued
    assert get_state(container, order_id) is OrderState.SYNCED  # report-only by default

    report = container.reconciler.run(auto_requeue=True)
    assert report.requeued_order_ids == [order_id]
    assert erp.get_order(order_id) is not None
    assert get_state(container, order_id) is OrderState.SYNCED
    with container.db.connection() as conn:
        reasons = [a.reason for a in repo.list_audit(conn, order_id)]
    assert "reconciliation auto-requeue: MISSING_IN_ERP" in reasons

    assert container.reconciler.run().anomalies == []


def test_amount_mismatch_is_reported_but_never_auto_fixed(
    container: Container, erp: MockERP
) -> None:
    order_id = _synced(container)
    erp.set_total_cents(order_id, 4500)

    report = container.reconciler.run(auto_requeue=True)

    [anomaly] = report.anomalies
    assert anomaly.type is AnomalyType.AMOUNT_MISMATCH
    assert (anomaly.storefront_total_cents, anomaly.erp_total_cents) == (4598, 4500)
    assert not anomaly.requeue_safe
    assert report.requeued_order_ids == []


def test_stuck_in_transit_respects_threshold(container: Container, clock: FakeClock) -> None:
    syncing = seed_order(container, OrderState.SYNCING_ERP, order_id="ord-a")
    retrying = seed_order(container, OrderState.FAILED_RETRYING, order_id="ord-b")

    clock.advance(seconds=STUCK_THRESHOLD_SECONDS - 1)
    assert container.reconciler.run().anomalies == []

    clock.advance(seconds=2)
    report = container.reconciler.run(auto_requeue=True)
    assert {(a.order_id, a.type) for a in report.anomalies} == {
        (syncing, AnomalyType.STUCK_IN_TRANSIT),
        (retrying, AnomalyType.STUCK_IN_TRANSIT),
    }
    assert report.requeued_order_ids == []  # stuck orders need a human: a worker may own them


def test_pre_sync_order_is_missing_only_after_threshold(
    container: Container, clock: FakeClock, erp: MockERP
) -> None:
    order_id = seed_order(container, OrderState.PAYMENT_VERIFIED)
    assert container.reconciler.run().anomalies == []

    clock.advance(seconds=STUCK_THRESHOLD_SECONDS + 1)
    report = container.reconciler.run(auto_requeue=True)

    [anomaly] = report.anomalies
    assert anomaly.type is AnomalyType.MISSING_IN_ERP
    assert anomaly.requeued
    assert get_state(container, order_id) is OrderState.SYNCED


def test_permanent_dead_letter_is_not_requeue_safe(container: Container) -> None:
    order_id = seed_order(
        container,
        OrderState.RECEIVED,
        line_items=[{"sku": "SKU-DISCONTINUED", "quantity": 1, "unit_price_cents": 4598}],
    )
    container.worker.process_order(order_id)

    report = container.reconciler.run(auto_requeue=True)

    [anomaly] = report.anomalies
    assert anomaly.type is AnomalyType.MISSING_IN_ERP
    assert not anomaly.requeue_safe
    assert report.requeued_order_ids == []
    assert get_state(container, order_id) is OrderState.DEAD_LETTER


def test_transient_dead_letter_is_requeued_once_erp_recovers(
    container: Container, erp: MockERP
) -> None:
    order_id = seed_order(container, OrderState.RECEIVED)
    erp.inject_faults(order_id, *[Fault.UNAVAILABLE] * 4)
    assert container.worker.process_order(order_id) is OrderState.DEAD_LETTER

    report = container.reconciler.run(auto_requeue=True)

    assert report.requeued_order_ids == [order_id]
    assert get_state(container, order_id) is OrderState.SYNCED
    with container.db.connection() as conn:
        assert repo.list_dead_letters(conn) == []


def test_unpaid_orders_are_ignored(container: Container, clock: FakeClock) -> None:
    seed_order(container, OrderState.RECEIVED, financial_status="pending", payment_reference=None)
    clock.advance(days=1)
    report = container.reconciler.run()
    assert report.orders_checked == 0
    assert report.anomalies == []


def test_reconcile_endpoint_returns_structured_report(
    client: TestClient, erp: MockERP
) -> None:
    client.post("/webhooks/orders", json=make_event(order_id="ord-1"))
    client.post("/webhooks/orders", json=make_event(order_id="ord-2"))
    erp.delete_order("ord-1")
    erp.set_total_cents("ord-2", 1)

    report = client.post("/reconcile").json()
    assert report["auto_requeue"] is False
    assert report["orders_checked"] == 2
    assert report["anomaly_counts"] == {
        "MISSING_IN_ERP": 1,
        "AMOUNT_MISMATCH": 1,
        "STUCK_IN_TRANSIT": 0,
    }

    requeued = client.post("/reconcile", json={"auto_requeue": True}).json()
    assert requeued["requeued_order_ids"] == ["ord-1"]
    assert client.get("/orders/ord-1").json()["state"] == "SYNCED"
    assert erp.get_order("ord-1") is not None


def test_reconcile_endpoint_accepts_threshold_override(
    client: TestClient, container: Container, clock: FakeClock
) -> None:
    seed_order(container, OrderState.SYNCING_ERP)
    clock.advance(seconds=61)

    default = client.post("/reconcile").json()
    override = client.post("/reconcile", json={"stuck_threshold_seconds": 60}).json()

    assert default["anomalies"] == []
    assert override["stuck_threshold_seconds"] == 60
    assert override["anomalies"][0]["type"] == "STUCK_IN_TRANSIT"
