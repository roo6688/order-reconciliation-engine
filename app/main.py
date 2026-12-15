"""FastAPI application factory.

Run locally with ``uvicorn app.main:app --reload``. The database is opened in the
lifespan hook, so importing this module has no side effects.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import __version__
from app.api import orders, reconcile, webhooks
from app.container import Container


def create_app(container: Container | None = None) -> FastAPI:
    """Create the API. Pass a pre-built :class:`Container` to inject fakes in tests."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if getattr(app.state, "container", None) is None:
            logging.basicConfig(
                level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
            )
            app.state.container = Container.build()
        try:
            yield
        finally:
            app.state.container.close()

    app = FastAPI(
        title="Order Reconciliation Engine",
        version=__version__,
        summary="Idempotent order ingestion, ERP sync with retries/DLQ, and reconciliation.",
        lifespan=lifespan,
    )
    app.state.container = container
    app.include_router(webhooks.router)
    app.include_router(orders.router)
    app.include_router(reconcile.router)

    @app.get("/healthz", tags=["ops"])
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app()
