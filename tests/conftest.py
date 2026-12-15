"""Shared fixtures: in-memory DB, frozen clock, recording sleep, fakes, HTTP client."""

from collections.abc import Iterator
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.container import Container
from app.main import create_app
from app.mock_erp import MockERP
from app.mock_payments import MockPaymentGateway
from tests.helpers import BASE_DELAY, STUCK_THRESHOLD_SECONDS, FakeClock


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(datetime(2026, 1, 1, 12, 0, tzinfo=UTC))


@pytest.fixture
def sleeps() -> list[float]:
    """Backoff delays requested by the worker. Nothing actually sleeps."""
    return []


@pytest.fixture
def erp() -> MockERP:
    return MockERP(invalid_skus={"SKU-DISCONTINUED"})


@pytest.fixture
def payments() -> MockPaymentGateway:
    return MockPaymentGateway(declined_references={"pi_declined"})


@pytest.fixture
def container(
    clock: FakeClock, sleeps: list[float], erp: MockERP, payments: MockPaymentGateway
) -> Iterator[Container]:
    settings = Settings(
        database_path=":memory:",
        max_retries=3,
        base_delay_seconds=BASE_DELAY,
        max_delay_seconds=8.0,
        stuck_threshold_seconds=STUCK_THRESHOLD_SECONDS,
    )
    built = Container.build(settings, erp=erp, payments=payments, clock=clock, sleep=sleeps.append)
    yield built
    built.close()


@pytest.fixture
def client(container: Container) -> Iterator[TestClient]:
    with TestClient(create_app(container)) as test_client:
        yield test_client
