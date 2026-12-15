"""Explicit order lifecycle.

Every state change in the system goes through :func:`assert_transition`, so an illegal
jump (for example ``RECEIVED -> SYNCED`` without payment verification) is a loud error
rather than silent data corruption.

    RECEIVED -> PAYMENT_VERIFIED -> SYNCING_ERP -> SYNCED
                                        |   ^
                                        v   |
                                  FAILED_RETRYING
                                        |
                                        v
                                   DEAD_LETTER   (also reachable directly from SYNCING_ERP)

``SYNCED`` and ``DEAD_LETTER`` are terminal. Leaving them requires an explicit manual
reset (an operator action, or reconciliation run with ``auto_requeue`` opted in).
"""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType


class OrderState(StrEnum):
    """Lifecycle states of a storefront order on its way into the ERP."""

    RECEIVED = "RECEIVED"
    PAYMENT_VERIFIED = "PAYMENT_VERIFIED"
    SYNCING_ERP = "SYNCING_ERP"
    SYNCED = "SYNCED"
    FAILED_RETRYING = "FAILED_RETRYING"
    DEAD_LETTER = "DEAD_LETTER"


ALLOWED_TRANSITIONS: Mapping[OrderState, frozenset[OrderState]] = MappingProxyType(
    {
        OrderState.RECEIVED: frozenset({OrderState.PAYMENT_VERIFIED}),
        OrderState.PAYMENT_VERIFIED: frozenset({OrderState.SYNCING_ERP}),
        OrderState.SYNCING_ERP: frozenset(
            {OrderState.SYNCED, OrderState.FAILED_RETRYING, OrderState.DEAD_LETTER}
        ),
        OrderState.FAILED_RETRYING: frozenset({OrderState.SYNCING_ERP, OrderState.DEAD_LETTER}),
        OrderState.SYNCED: frozenset(),
        OrderState.DEAD_LETTER: frozenset(),
    }
)
"""Transitions the automated pipeline may perform on its own."""

MANUAL_RESET_TRANSITIONS: Mapping[OrderState, frozenset[OrderState]] = MappingProxyType(
    {
        # Operator replays a dead-lettered order after fixing the root cause.
        OrderState.DEAD_LETTER: frozenset({OrderState.PAYMENT_VERIFIED}),
        # Reconciliation found a "synced" order missing from the ERP (silent drift).
        OrderState.SYNCED: frozenset({OrderState.PAYMENT_VERIFIED}),
    }
)
"""Transitions out of terminal states; only legal with ``manual_reset=True``."""

TERMINAL_STATES: frozenset[OrderState] = frozenset(
    state for state, targets in ALLOWED_TRANSITIONS.items() if not targets
)
IN_FLIGHT_STATES: frozenset[OrderState] = frozenset(
    {OrderState.SYNCING_ERP, OrderState.FAILED_RETRYING}
)
PRE_SYNC_STATES: frozenset[OrderState] = frozenset(
    {OrderState.RECEIVED, OrderState.PAYMENT_VERIFIED}
)


class InvalidStateTransitionError(Exception):
    """Raised when code attempts a transition that is not in the transition map."""

    def __init__(self, current: OrderState, target: OrderState, *, manual_reset: bool = False):
        self.current = current
        self.target = target
        needs_reset = not manual_reset and target in MANUAL_RESET_TRANSITIONS.get(
            current, frozenset()
        )
        hint = " (requires an explicit manual reset)" if needs_reset else ""
        super().__init__(f"Illegal order state transition {current} -> {target}{hint}")


def can_transition(
    current: OrderState, target: OrderState, *, manual_reset: bool = False
) -> bool:
    """Return whether ``current -> target`` is legal."""
    if target in ALLOWED_TRANSITIONS[current]:
        return True
    return manual_reset and target in MANUAL_RESET_TRANSITIONS.get(current, frozenset())


def assert_transition(
    current: OrderState, target: OrderState, *, manual_reset: bool = False
) -> None:
    """Raise :class:`InvalidStateTransitionError` unless ``current -> target`` is legal."""
    if not can_transition(current, target, manual_reset=manual_reset):
        raise InvalidStateTransitionError(current, target, manual_reset=manual_reset)
