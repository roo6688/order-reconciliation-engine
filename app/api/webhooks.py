"""``POST /webhooks/orders``: idempotent storefront event intake."""

from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, Header, HTTPException, Response, status

from app.container import Container, get_container
from app.ingestion import IdempotencyConflictError, ingest_order_event
from app.models import OrderWebhook, WebhookAck

router = APIRouter(tags=["webhooks"])


@router.post(
    "/webhooks/orders",
    response_model=WebhookAck,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        200: {"model": WebhookAck, "description": "Duplicate delivery; existing state returned"},
        409: {"description": "Idempotency key reused with a different payload"},
    },
)
def receive_order_webhook(
    event: OrderWebhook,
    response: Response,
    background: BackgroundTasks,
    container: Annotated[Container, Depends(get_container)],
    x_idempotency_key: Annotated[str | None, Header(min_length=1, max_length=255)] = None,
) -> WebhookAck:
    """Accept an order event exactly once.

    The idempotency key is the ``X-Idempotency-Key`` header, falling back to the payload's
    ``event_id``; prior deliveries are matched on either. New events return ``202`` and
    schedule processing; duplicates return ``200`` with the current order state and
    trigger nothing.
    """
    try:
        result = ingest_order_event(
            container.db,
            event,
            idempotency_key=x_idempotency_key or event.event_id,
            clock=container.clock,
        )
    except IdempotencyConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    if result.duplicate:
        response.status_code = status.HTTP_200_OK
    if result.should_process:
        background.add_task(container.worker.process_order, result.order.order_id)
    return WebhookAck(duplicate=result.duplicate, order=result.order.to_view())
