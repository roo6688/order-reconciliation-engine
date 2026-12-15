"""In-process stand-in for a payment provider (Stripe-style PaymentIntent lookup)."""

import threading
from collections.abc import Iterable


class MockPaymentGateway:
    """Verifies that a payment reference exists and covers the order total.

    Records every call so tests can prove that duplicate webhooks never re-trigger
    payment side effects.
    """

    def __init__(self, *, declined_references: Iterable[str] = ()) -> None:
        self.declined_references: set[str] = set(declined_references)
        self.calls: list[tuple[str | None, int]] = []
        self._lock = threading.Lock()

    def verify_payment(self, payment_reference: str | None, amount_cents: int) -> bool:
        """Return ``True`` when the payment is captured for ``amount_cents``."""
        with self._lock:
            self.calls.append((payment_reference, amount_cents))
        return bool(payment_reference) and payment_reference not in self.declined_references
