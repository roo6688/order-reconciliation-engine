"""Pydantic v2 schemas for the HTTP API and internal records.

All monetary values are integer minor units (``*_cents``) typed as ``StrictInt``:
a JSON float such as ``19.99`` is rejected at the boundary instead of being rounded.
"""

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator

from app.state_machine import OrderState

Cents = Annotated[StrictInt, Field(ge=0, description="Amount in integer minor units")]
Quantity = Annotated[StrictInt, Field(gt=0)]


class LineItem(BaseModel):
    """A single order line as sent by the storefront."""

    # Like the order payload, tolerate fields we don't use (title, variant_id, ...).
    model_config = ConfigDict(frozen=True, extra="ignore")

    sku: str = Field(min_length=1, max_length=64)
    quantity: Quantity
    unit_price_cents: Cents


class OrderWebhook(BaseModel):
    """Inbound storefront order event (Shopify/Stripe-style, sanitized)."""

    # Storefronts add fields over time; unknown keys must not break ingestion.
    model_config = ConfigDict(extra="ignore")

    event_id: str = Field(min_length=1, max_length=255)
    order_id: str = Field(min_length=1, max_length=64)
    financial_status: Literal["pending", "paid"]
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    total_cents: Cents
    payment_reference: str | None = Field(default=None, max_length=255)
    line_items: list[LineItem] = Field(min_length=1)

    @model_validator(mode="after")
    def _paid_orders_need_payment_reference(self) -> "OrderWebhook":
        if self.financial_status == "paid" and not self.payment_reference:
            raise ValueError("payment_reference is required when financial_status is 'paid'")
        return self


class OrderView(BaseModel):
    """Public representation of an order's current state."""

    order_id: str
    state: OrderState
    financial_status: str
    currency: str
    total_cents: int
    sync_attempts: int
    last_error: str | None
    erp_reference: str | None
    created_at: datetime
    updated_at: datetime


class WebhookAck(BaseModel):
    """Response body for ``POST /webhooks/orders``."""

    duplicate: bool
    order: OrderView


class AuditEntry(BaseModel):
    """One row of the append-only state-change log."""

    previous_state: OrderState | None
    new_state: OrderState
    reason: str
    created_at: datetime


class DeadLetterView(BaseModel):
    """A dead-lettered sync attempt with its full error context."""

    id: int
    order_id: str
    error_kind: Literal["transient", "permanent"]
    error_code: str | None
    error_message: str
    attempts: int
    context: dict[str, Any]
    created_at: datetime
    resolved_at: datetime | None


class ReconcileRequest(BaseModel):
    """Optional body for ``POST /reconcile``."""

    auto_requeue: bool = False
    stuck_threshold_seconds: Annotated[int, Field(gt=0)] | None = None


class AnomalyType(StrEnum):
    """Categories of drift between the storefront and the ERP."""

    MISSING_IN_ERP = "MISSING_IN_ERP"
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    STUCK_IN_TRANSIT = "STUCK_IN_TRANSIT"


class Anomaly(BaseModel):
    """A single reconciliation finding."""

    type: AnomalyType
    order_id: str
    local_state: OrderState
    storefront_total_cents: int
    erp_total_cents: int | None
    age_seconds: int
    detail: str
    requeue_safe: bool
    requeued: bool = False


class ReconciliationReport(BaseModel):
    """Structured output of one reconciliation run."""

    run_id: str
    generated_at: datetime
    auto_requeue: bool
    stuck_threshold_seconds: int
    orders_checked: int
    anomaly_counts: dict[AnomalyType, int]
    anomalies: list[Anomaly]
    requeued_order_ids: list[str]
