"""ERP sync: exponential backoff, transient vs permanent failures, DLQ, manual reset."""

import pytest
from fastapi.testclient import TestClient

from app import repository as repo
from app.container import Container
from app.ingestion import ingest_order_event
from app.mock_erp import ERPRecord, Fault, MockERP
from app.mock_payments import MockPaymentGateway
from app.models import OrderWebhook
from app.state_machine import InvalidStateTransitionError, OrderState
from app.worker import RetryPolicy
from tests.helpers import BASE_DELAY, make_event, seed_order


def _audit_states(container: Container, order_id: str) -> list[str]:
    with container.db.connection() as conn:
        return [a.new_state.value for a in repo.list_audit(conn, order_id)]


def _dead_letters(container: Container) -> list:
    with container.db.connection() as conn:
        return repo.list_dead_letters(conn, unresolved_only=False)


def test_transient_failures_are_retried_with_exponential_backoff(
    container: Container, erp: MockERP, sleeps: list[float]
) -> None:
    order_id = seed_order(container, OrderState.RECEIVED)
    erp.inject_faults(order_id, Fault.UNAVAILABLE, Fault.TIMEOUT)

    assert container.worker.process_order(order_id) is OrderState.SYNCED

    assert sleeps == pytest.approx([BASE_DELAY, BASE_DELAY * 2])
    assert erp.create_calls == 3
    assert _audit_states(container, order_id) == [
        "RECEIVED",
        "PAYMENT_VERIFIED",
        "SYNCING_ERP",
        "FAILED_RETRYING",
        "SYNCING_ERP",
        "FAILED_RETRYING",
        "SYNCING_ERP",
        "SYNCED",
    ]
    with container.db.connection() as conn:
        order = repo.require_order(conn, order_id)
    assert order.sync_attempts == 3
    assert order.last_error is None


def test_exhausted_retries_move_order_to_dead_letter(
    container: Container, erp: MockERP, sleeps: list[float]
) -> None:
    order_id = seed_order(container, OrderState.RECEIVED)
    erp.inject_faults(order_id, *[Fault.UNAVAILABLE] * 10)

    assert container.worker.process_order(order_id) is OrderState.DEAD_LETTER

    # max_retries=3 -> 4 attempts, 3 backoff sleeps.
    assert erp.create_calls == 4
    assert sleeps == pytest.approx([0.1, 0.2, 0.4])
    [dead] = _dead_letters(container)
    assert dead.error_kind == "transient"
    assert dead.error_code == "503"
    assert dead.attempts == 4
    assert dead.context["erp_request"]["external_order_id"] == order_id
    assert dead.context["erp_request"]["total_cents"] == 4598


def test_permanent_failure_dead_letters_immediately(
    container: Container, erp: MockERP, sleeps: list[float]
) -> None:
    order_id = seed_order(
        container,
        OrderState.RECEIVED,
        line_items=[{"sku": "SKU-DISCONTINUED", "quantity": 1, "unit_price_cents": 4598}],
    )

    assert container.worker.process_order(order_id) is OrderState.DEAD_LETTER

    assert erp.create_calls == 1
    assert sleeps == []
    [dead] = _dead_letters(container)
    assert dead.error_kind == "permanent"
    assert dead.error_code == "422"
    assert "SKU-DISCONTINUED" in dead.error_message


def test_timeout_after_commit_is_safe_to_retry(container: Container, erp: MockERP) -> None:
    """The ERP wrote the order but the ack was lost; the retry must not duplicate it."""
    order_id = seed_order(container, OrderState.RECEIVED)
    erp.inject_faults(order_id, Fault.TIMEOUT_AFTER_COMMIT)

    assert container.worker.process_order(order_id) is OrderState.SYNCED

    assert erp.create_calls == 2
    assert len(erp.snapshot()) == 1
    assert erp.get_order(order_id).erp_reference == "ERP-000001"


def test_unexpected_errors_are_treated_as_transient(
    container: Container, monkeypatch: pytest.MonkeyPatch, erp: MockERP
) -> None:
    order_id = seed_order(container, OrderState.RECEIVED)
    real_create = erp.create_order
    calls = {"n": 0}

    def flaky(request: object) -> ERPRecord:
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionResetError("peer reset")
        return real_create(request)

    monkeypatch.setattr(erp, "create_order", flaky)
    assert container.worker.process_order(order_id) is OrderState.SYNCED
    assert calls["n"] == 2


def test_resume_after_crash_in_failed_retrying_respects_retry_budget(
    container: Container, erp: MockERP
) -> None:
    order_id = seed_order(container, OrderState.FAILED_RETRYING)
    with container.db.transaction() as conn:
        conn.execute("UPDATE orders SET sync_attempts = 3 WHERE order_id = ?", (order_id,))
    erp.inject_faults(order_id, Fault.UNAVAILABLE)

    # Attempt 4 is the last allowed one (1 + max_retries).
    assert container.worker.process_order(order_id) is OrderState.DEAD_LETTER
    assert erp.create_calls == 1


def test_dead_letter_orders_are_frozen(container: Container, erp: MockERP) -> None:
    order_id = seed_order(container, OrderState.RECEIVED)
    erp.inject_faults(order_id, *[Fault.UNAVAILABLE] * 4)
    container.worker.process_order(order_id)
    calls_before = erp.create_calls

    # Re-running the worker is a no-op ...
    assert container.worker.process_order(order_id) is OrderState.DEAD_LETTER
    assert erp.create_calls == calls_before
    # ... and code cannot move it without an explicit manual reset.
    with pytest.raises(InvalidStateTransitionError), container.db.transaction() as conn:
        repo.transition(
            conn, order_id, OrderState.SYNCING_ERP, reason="sneaky", now=container.clock()
        )


def test_order_already_syncing_elsewhere_is_left_alone(container: Container, erp: MockERP) -> None:
    order_id = seed_order(container, OrderState.SYNCING_ERP)
    assert container.worker.process_order(order_id) is OrderState.SYNCING_ERP
    assert erp.create_calls == 0


def test_manual_reset_replays_dead_letter_after_fix(
    client: TestClient, container: Container, erp: MockERP
) -> None:
    payload = make_event(
        line_items=[{"sku": "SKU-DISCONTINUED", "quantity": 1, "unit_price_cents": 4598}]
    )
    client.post("/webhooks/orders", json=payload)
    assert client.get("/orders/ord-1001").json()["state"] == "DEAD_LETTER"
    assert len(client.get("/dead-letters").json()) == 1

    erp.invalid_skus.discard("SKU-DISCONTINUED")  # operator fixes the catalog
    response = client.post("/orders/ord-1001/reset")

    assert response.status_code == 202
    assert client.get("/orders/ord-1001").json()["state"] == "SYNCED"
    assert client.get("/dead-letters").json() == []
    [resolved] = client.get("/dead-letters", params={"include_resolved": True}).json()
    assert resolved["resolved_at"] is not None


def test_manual_reset_rejected_unless_dead_lettered(client: TestClient) -> None:
    client.post("/webhooks/orders", json=make_event())
    assert client.post("/orders/ord-1001/reset").status_code == 409
    assert client.post("/orders/missing/reset").status_code == 404


def test_retry_policy_caps_delay_and_supports_jitter() -> None:
    policy = RetryPolicy(base_delay=1.0, max_delay=5.0)
    assert [policy.delay_for(n) for n in range(1, 6)] == [1.0, 2.0, 4.0, 5.0, 5.0]

    jittered = RetryPolicy(base_delay=1.0, jitter=True, uniform=lambda lo, hi: hi / 2)
    assert jittered.delay_for(3) == 2.0

    with pytest.raises(ValueError):
        RetryPolicy(max_retries=-1)
    with pytest.raises(ValueError):
        policy.delay_for(0)


def test_order_changed_during_payment_verification_is_not_advanced(
    container: Container,
    erp: MockERP,
    payments: MockPaymentGateway,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A newer webhook lands while the provider call is in flight: never advance on stale terms."""
    order_id = seed_order(container, OrderState.RECEIVED)
    real_verify = payments.verify_payment

    def verify_while_order_changes(reference: str | None, amount_cents: int) -> bool:
        newer = OrderWebhook.model_validate(make_event(event_id="evt-amended", total_cents=9999))
        result = ingest_order_event(
            container.db, newer, idempotency_key="evt-amended", clock=container.clock
        )
        assert result.should_process  # the newer event schedules its own run
        return real_verify(reference, amount_cents)

    monkeypatch.setattr(payments, "verify_payment", verify_while_order_changes)
    assert container.worker.process_order(order_id) is OrderState.RECEIVED
    assert erp.create_calls == 0

    monkeypatch.setattr(payments, "verify_payment", real_verify)
    assert container.worker.process_order(order_id) is OrderState.SYNCED
    assert payments.calls == [("pi_ord-1001", 4598), ("pi_ord-1001", 9999)]
    assert erp.get_order(order_id).total_cents == 9999
