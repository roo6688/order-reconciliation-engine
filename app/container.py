"""Composition root: wires settings, storage, external clients and services together."""

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

from fastapi import Request

from app.clock import Clock, utc_now
from app.config import Settings
from app.db import Database
from app.mock_erp import MockERP
from app.mock_payments import MockPaymentGateway
from app.reconciler import Reconciler
from app.worker import OrderWorker, RetryPolicy


@dataclass
class Container:
    """Everything a request handler needs, built once per application."""

    settings: Settings
    db: Database
    erp: MockERP
    payments: MockPaymentGateway
    worker: OrderWorker
    reconciler: Reconciler
    clock: Clock

    @classmethod
    def build(
        cls,
        settings: Settings | None = None,
        *,
        erp: MockERP | None = None,
        payments: MockPaymentGateway | None = None,
        clock: Clock = utc_now,
        sleep: Callable[[float], None] = time.sleep,
    ) -> "Container":
        """Build a container; every collaborator can be swapped for tests."""
        settings = settings or Settings.from_env()
        db = Database(settings.database_path)
        erp = erp or MockERP()
        payments = payments or MockPaymentGateway()
        policy = RetryPolicy(
            max_retries=settings.max_retries,
            base_delay=settings.base_delay_seconds,
            max_delay=settings.max_delay_seconds,
        )
        worker = OrderWorker(db, erp, payments, policy=policy, sleep=sleep, clock=clock)
        reconciler = Reconciler(
            db,
            erp,
            worker,
            stuck_threshold=timedelta(seconds=settings.stuck_threshold_seconds),
            clock=clock,
        )
        return cls(settings, db, erp, payments, worker, reconciler, clock)

    def close(self) -> None:
        self.db.close()


def get_container(request: Request) -> Container:
    """FastAPI dependency returning the application's container."""
    return request.app.state.container
