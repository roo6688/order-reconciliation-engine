"""Order inspection and operator actions (audit trail, DLQ, manual reset)."""

from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status

from app import repository as repo
from app.container import Container, get_container
from app.models import AuditEntry, DeadLetterView, OrderView
from app.repository import StaleStateError
from app.state_machine import InvalidStateTransitionError, OrderState

router = APIRouter(tags=["orders"])

ContainerDep = Annotated[Container, Depends(get_container)]


def _order_or_404(container: Container, order_id: str) -> repo.OrderRecord:
    with container.db.connection() as conn:
        order = repo.get_order(conn, order_id)
    if order is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Order {order_id} not found")
    return order


@router.get("/orders/{order_id}", response_model=OrderView)
def get_order(order_id: str, container: ContainerDep) -> OrderView:
    """Current state of one order."""
    return _order_or_404(container, order_id).to_view()


@router.get("/orders/{order_id}/audit", response_model=list[AuditEntry])
def get_order_audit(order_id: str, container: ContainerDep) -> list[AuditEntry]:
    """Every state change for an order, oldest first."""
    _order_or_404(container, order_id)
    with container.db.connection() as conn:
        return repo.list_audit(conn, order_id)


@router.post(
    "/orders/{order_id}/reset",
    response_model=OrderView,
    status_code=status.HTTP_202_ACCEPTED,
    responses={409: {"description": "Order is not in DEAD_LETTER"}},
)
def reset_dead_letter(
    order_id: str, background: BackgroundTasks, container: ContainerDep
) -> OrderView:
    """Operator replay of a dead-lettered order (after fixing the root cause)."""
    _order_or_404(container, order_id)
    try:
        order = container.worker.reset_for_resync(
            order_id, expected=OrderState.DEAD_LETTER, reason="manual reset via API"
        )
    except (StaleStateError, InvalidStateTransitionError) as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    background.add_task(container.worker.process_order, order_id)
    return order.to_view()


@router.get("/dead-letters", response_model=list[DeadLetterView])
def list_dead_letters(
    container: ContainerDep, include_resolved: bool = False
) -> list[DeadLetterView]:
    """Dead-lettered orders awaiting operator attention."""
    with container.db.connection() as conn:
        return repo.list_dead_letters(conn, unresolved_only=not include_resolved)
