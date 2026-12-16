"""Cross-system reconciliation between the storefront (authoritative) and the ERP.

Retries and DLQs handle failures we *see*. Reconciliation catches the ones we don't:
an ERP that drops a record after acknowledging it, an amount edited out-of-band, or a
worker that crashed mid-sync and left an order in limbo.

Classification of each paid storefront order:

====================  ===================================================  ===========
Local state           Condition                                            Finding
====================  ===================================================  ===========
SYNCING_ERP /         older than threshold                                 STUCK
FAILED_RETRYING
RECEIVED /            older than threshold and absent from ERP             MISSING
PAYMENT_VERIFIED
SYNCED / DEAD_LETTER  absent from ERP                                      MISSING
any (non-stuck)       present in ERP with a different total                MISMATCH
====================  ===================================================  ===========

Orders younger than the threshold in a pre-sync or in-flight state are skipped: they
are simply still moving through the pipeline.
"""

import logging
import uuid
from collections.abc import Callable
from datetime import timedelta

from app import repository as repo
from app.clock import Clock, utc_now
from app.db import Database
from app.mock_erp import ERPRecord
from app.models import Anomaly, AnomalyType, ReconciliationReport
from app.repository import OrderRecord, StaleStateError
from app.state_machine import IN_FLIGHT_STATES, PRE_SYNC_STATES, OrderState
from app.worker import ERPClient, OrderWorker

logger = logging.getLogger(__name__)

Dispatch = Callable[[str], object]


def _anomaly(
    kind: AnomalyType,
    order: OrderRecord,
    erp_record: ERPRecord | None,
    age: timedelta,
    detail: str,
    *,
    safe: bool = False,
) -> Anomaly:
    return Anomaly(
        type=kind,
        order_id=order.order_id,
        local_state=order.state,
        storefront_total_cents=order.total_cents,
        erp_total_cents=erp_record.total_cents if erp_record else None,
        age_seconds=int(age.total_seconds()),
        detail=detail,
        requeue_safe=safe,
    )


class Reconciler:
    """Compares local order records with an ERP snapshot and reports drift."""

    def __init__(
        self,
        db: Database,
        erp: ERPClient,
        worker: OrderWorker,
        *,
        stuck_threshold: timedelta = timedelta(minutes=15),
        clock: Clock = utc_now,
    ) -> None:
        self.db = db
        self.erp = erp
        self.worker = worker
        self.stuck_threshold = stuck_threshold
        self._clock = clock

    def run(
        self,
        *,
        auto_requeue: bool = False,
        stuck_threshold: timedelta | None = None,
        dispatch: Dispatch | None = None,
    ) -> ReconciliationReport:
        """Produce a report; with ``auto_requeue`` also re-drive safe MISSING_IN_ERP orders.

        ``dispatch`` schedules processing of a requeued order (the API passes a
        background-task scheduler); it defaults to processing inline.
        """
        threshold = stuck_threshold or self.stuck_threshold
        dispatch = dispatch or self.worker.process_order
        now = self._clock()

        with self.db.connection() as conn:
            orders = repo.list_orders(conn, financial_status="paid")
        erp_records = self.erp.snapshot()

        anomalies: list[Anomaly] = []
        for order in orders:
            age = now - order.state_changed_at
            erp_record = erp_records.get(order.order_id)

            if order.state in IN_FLIGHT_STATES:
                if age > threshold:
                    detail = (
                        f"in {order.state} for {int(age.total_seconds())}s "
                        f"(threshold {int(threshold.total_seconds())}s)"
                    )
                    anomalies.append(
                        _anomaly(AnomalyType.STUCK_IN_TRANSIT, order, erp_record, age, detail)
                    )
                continue

            if order.state in PRE_SYNC_STATES and age <= threshold:
                continue

            if erp_record is None:
                safe, detail = self._requeue_safety(order)
                anomalies.append(
                    _anomaly(AnomalyType.MISSING_IN_ERP, order, None, age, detail, safe=safe)
                )
            elif erp_record.total_cents != order.total_cents:
                detail = (
                    f"storefront {order.total_cents}c vs ERP {erp_record.total_cents}c "
                    f"({erp_record.erp_reference}); requires human review"
                )
                anomalies.append(
                    _anomaly(AnomalyType.AMOUNT_MISMATCH, order, erp_record, age, detail)
                )

        requeued: list[str] = []
        if auto_requeue:
            for anomaly in anomalies:
                eligible = anomaly.type is AnomalyType.MISSING_IN_ERP and anomaly.requeue_safe
                if eligible and self._requeue(anomaly, dispatch):
                    anomaly.requeued = True
                    requeued.append(anomaly.order_id)

        counts = {kind: 0 for kind in AnomalyType}
        for anomaly in anomalies:
            counts[anomaly.type] += 1

        return ReconciliationReport(
            run_id=str(uuid.uuid4()),
            generated_at=now,
            auto_requeue=auto_requeue,
            stuck_threshold_seconds=int(threshold.total_seconds()),
            orders_checked=len(orders),
            anomaly_counts=counts,
            anomalies=anomalies,
            requeued_order_ids=requeued,
        )

    def _requeue_safety(self, order: OrderRecord) -> tuple[bool, str]:
        """Decide whether re-driving a MISSING_IN_ERP order is safe to automate."""
        if order.state is OrderState.DEAD_LETTER:
            with self.db.connection() as conn:
                dead_letter = repo.latest_dead_letter(conn, order.order_id)
            if dead_letter is None or dead_letter.error_kind == "permanent":
                return False, (
                    "dead-lettered with a permanent error; replaying would fail again, "
                    "fix the data and reset manually"
                )
            return True, "dead-lettered after exhausting transient retries; ERP may have recovered"
        if order.state is OrderState.SYNCED:
            return True, f"marked SYNCED ({order.erp_reference}) but absent from ERP (drift)"
        return True, f"paid but never reached the ERP; stalled in {order.state}"

    def _requeue(self, anomaly: Anomaly, dispatch: Dispatch) -> bool:
        try:
            if anomaly.local_state in (OrderState.SYNCED, OrderState.DEAD_LETTER):
                self.worker.reset_for_resync(
                    anomaly.order_id,
                    expected=anomaly.local_state,
                    reason="reconciliation auto-requeue: MISSING_IN_ERP",
                )
        except StaleStateError as exc:
            logger.info("skip requeue of %s: %s", anomaly.order_id, exc)
            return False
        dispatch(anomaly.order_id)
        return True
