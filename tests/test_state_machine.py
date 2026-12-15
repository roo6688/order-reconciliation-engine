"""The transition map is the contract; these tests pin it down exhaustively."""

import itertools

import pytest

from app import repository as repo
from app.container import Container
from app.state_machine import (
    ALLOWED_TRANSITIONS,
    MANUAL_RESET_TRANSITIONS,
    TERMINAL_STATES,
    InvalidStateTransitionError,
    OrderState,
    assert_transition,
    can_transition,
)
from tests.helpers import seed_order

S = OrderState

EXPECTED_EDGES = {
    (S.RECEIVED, S.PAYMENT_VERIFIED),
    (S.PAYMENT_VERIFIED, S.SYNCING_ERP),
    (S.SYNCING_ERP, S.SYNCED),
    (S.SYNCING_ERP, S.FAILED_RETRYING),
    (S.SYNCING_ERP, S.DEAD_LETTER),
    (S.FAILED_RETRYING, S.SYNCING_ERP),
    (S.FAILED_RETRYING, S.DEAD_LETTER),
}


def test_every_state_has_an_entry_in_the_transition_map() -> None:
    assert set(ALLOWED_TRANSITIONS) == set(OrderState)


def test_terminal_states() -> None:
    assert TERMINAL_STATES == {S.SYNCED, S.DEAD_LETTER}


@pytest.mark.parametrize(("current", "target"), list(itertools.product(OrderState, OrderState)))
def test_transition_matrix_matches_spec(current: OrderState, target: OrderState) -> None:
    allowed = (current, target) in EXPECTED_EDGES
    assert can_transition(current, target) is allowed
    if not allowed:
        with pytest.raises(InvalidStateTransitionError):
            assert_transition(current, target)


def test_cannot_skip_payment_verification() -> None:
    with pytest.raises(InvalidStateTransitionError, match="RECEIVED -> SYNCED"):
        assert_transition(S.RECEIVED, S.SYNCED)


def test_dead_letter_is_frozen_without_manual_reset() -> None:
    with pytest.raises(InvalidStateTransitionError, match="requires an explicit manual reset"):
        assert_transition(S.DEAD_LETTER, S.PAYMENT_VERIFIED)
    assert can_transition(S.DEAD_LETTER, S.PAYMENT_VERIFIED, manual_reset=True)


def test_manual_reset_does_not_open_arbitrary_jumps() -> None:
    for state in (S.SYNCED, S.SYNCING_ERP, S.FAILED_RETRYING):
        assert not can_transition(S.DEAD_LETTER, state, manual_reset=True)
    assert set(MANUAL_RESET_TRANSITIONS) <= TERMINAL_STATES


def test_repository_transition_enforces_map_and_writes_nothing_on_failure(
    container: Container,
) -> None:
    order_id = seed_order(container, S.RECEIVED)
    with pytest.raises(InvalidStateTransitionError):
        with container.db.transaction() as conn:
            repo.transition(conn, order_id, S.SYNCED, reason="skip", now=container.clock())

    with container.db.connection() as conn:
        assert repo.require_order(conn, order_id).state is S.RECEIVED
        assert len(repo.list_audit(conn, order_id)) == 1


def test_repository_transition_writes_audit_row(container: Container) -> None:
    order_id = seed_order(container, S.RECEIVED)
    with container.db.transaction() as conn:
        repo.transition(
            conn, order_id, S.PAYMENT_VERIFIED, reason="verified", now=container.clock()
        )
        audit = repo.list_audit(conn, order_id)

    assert [(a.previous_state, a.new_state) for a in audit] == [
        (None, S.RECEIVED),
        (S.RECEIVED, S.PAYMENT_VERIFIED),
    ]
    assert audit[-1].reason == "verified"
    assert audit[-1].created_at == container.clock()


def test_compare_and_set_rejects_stale_expectation(container: Container) -> None:
    order_id = seed_order(container, S.PAYMENT_VERIFIED)
    with pytest.raises(repo.StaleStateError):
        with container.db.transaction() as conn:
            repo.transition(
                conn,
                order_id,
                S.PAYMENT_VERIFIED,
                reason="x",
                now=container.clock(),
                expected=S.RECEIVED,
            )
