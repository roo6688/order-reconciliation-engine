"""``POST /reconcile``: storefront vs ERP drift report."""

from datetime import timedelta
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Body, Depends

from app.container import Container, get_container
from app.models import ReconcileRequest, ReconciliationReport

router = APIRouter(tags=["reconciliation"])


@router.post("/reconcile", response_model=ReconciliationReport)
def reconcile(
    background: BackgroundTasks,
    container: Annotated[Container, Depends(get_container)],
    request: Annotated[ReconcileRequest | None, Body()] = None,
) -> ReconciliationReport:
    """Run reconciliation; with ``auto_requeue`` safe MISSING_IN_ERP orders are re-driven."""
    request = request or ReconcileRequest()
    threshold = (
        timedelta(seconds=request.stuck_threshold_seconds)
        if request.stuck_threshold_seconds
        else None
    )
    return container.reconciler.run(
        auto_requeue=request.auto_requeue,
        stuck_threshold=threshold,
        dispatch=lambda order_id: background.add_task(
            container.worker.process_order, order_id
        ),
    )
