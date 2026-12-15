"""Data access for orders, idempotency keys, audit logs and dead letters.

Every function takes an open connection so callers decide the transaction boundary:
the ingestion path, for instance, writes the order, its audit row and its idempotency
key in *one* transaction.
"""

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from app.clock import from_db, to_db
from app.models import AuditEntry, DeadLetterView, LineItem, OrderView, OrderWebhook
from app.state_machine import OrderState, assert_transition

# Columns a transition may update alongside the state. Whitelisted because the names
# are interpolated into SQL.
_MUTABLE_COLUMNS = frozenset({"sync_attempts", "last_error", "erp_reference"})


class OrderNotFoundError(LookupError):
    """No order exists with the given id."""


class StaleStateError(RuntimeError):
    """The order is not in the state the caller expected (another actor moved it)."""

    def __init__(self, order_id: str, expected: OrderState, actual: OrderState) -> None:
        self.order_id = order_id
        self.expected = expected
        self.actual = actual
        super().__init__(f"Order {order_id} is {actual}, expected {expected}")


@dataclass(frozen=True, slots=True)
class OrderRecord:
    """An order row, decoded."""

    order_id: str
    state: OrderState
    financial_status: str
    currency: str
    total_cents: int
    payment_reference: str | None
    line_items: tuple[LineItem, ...]
    sync_attempts: int
    last_error: str | None
    erp_reference: str | None
    created_at: datetime
    updated_at: datetime
    state_changed_at: datetime

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "OrderRecord":
        return cls(
            order_id=row["order_id"],
            state=OrderState(row["state"]),
            financial_status=row["financial_status"],
            currency=row["currency"],
            total_cents=row["total_cents"],
            payment_reference=row["payment_reference"],
            line_items=tuple(LineItem(**item) for item in json.loads(row["line_items_json"])),
            sync_attempts=row["sync_attempts"],
            last_error=row["last_error"],
            erp_reference=row["erp_reference"],
            created_at=from_db(row["created_at"]),
            updated_at=from_db(row["updated_at"]),
            state_changed_at=from_db(row["state_changed_at"]),
        )

    def to_view(self) -> OrderView:
        return OrderView(
            order_id=self.order_id,
            state=self.state,
            financial_status=self.financial_status,
            currency=self.currency,
            total_cents=self.total_cents,
            sync_attempts=self.sync_attempts,
            last_error=self.last_error,
            erp_reference=self.erp_reference,
            created_at=self.created_at,
            updated_at=self.updated_at,
        )


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
    idempotency_key: str
    event_id: str
    order_id: str
    request_hash: str


def _line_items_json(items: list[LineItem]) -> str:
    return json.dumps([item.model_dump() for item in items], separators=(",", ":"))


# --- orders -------------------------------------------------------------------------


def get_order(conn: sqlite3.Connection, order_id: str) -> OrderRecord | None:
    row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
    return OrderRecord.from_row(row) if row else None


def require_order(conn: sqlite3.Connection, order_id: str) -> OrderRecord:
    order = get_order(conn, order_id)
    if order is None:
        raise OrderNotFoundError(order_id)
    return order


def list_orders(
    conn: sqlite3.Connection, *, financial_status: str | None = None
) -> list[OrderRecord]:
    if financial_status is None:
        rows = conn.execute("SELECT * FROM orders ORDER BY created_at, order_id").fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM orders WHERE financial_status = ? ORDER BY created_at, order_id",
            (financial_status,),
        ).fetchall()
    return [OrderRecord.from_row(row) for row in rows]


def insert_order(conn: sqlite3.Connection, event: OrderWebhook, now: datetime) -> OrderRecord:
    """Create an order in ``RECEIVED`` and write its first audit row."""
    ts = to_db(now)
    conn.execute(
        """
        INSERT INTO orders (order_id, state, financial_status, currency, total_cents,
                            payment_reference, line_items_json, created_at, updated_at,
                            state_changed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            event.order_id,
            OrderState.RECEIVED.value,
            event.financial_status,
            event.currency,
            event.total_cents,
            event.payment_reference,
            _line_items_json(event.line_items),
            ts,
            ts,
            ts,
        ),
    )
    insert_audit(
        conn, event.order_id, None, OrderState.RECEIVED, f"webhook {event.event_id}", now
    )
    return require_order(conn, event.order_id)


def apply_event_to_received_order(
    conn: sqlite3.Connection, event: OrderWebhook, now: datetime
) -> OrderRecord:
    """Refresh a not-yet-verified order with a newer storefront event (e.g. pending -> paid)."""
    cur = conn.execute(
        """
        UPDATE orders
           SET financial_status = ?, currency = ?, total_cents = ?, payment_reference = ?,
               line_items_json = ?, updated_at = ?
         WHERE order_id = ? AND state = ?
        """,
        (
            event.financial_status,
            event.currency,
            event.total_cents,
            event.payment_reference,
            _line_items_json(event.line_items),
            to_db(now),
            event.order_id,
            OrderState.RECEIVED.value,
        ),
    )
    order = require_order(conn, event.order_id)
    if cur.rowcount != 1:
        raise StaleStateError(event.order_id, OrderState.RECEIVED, order.state)
    return order


def transition(
    conn: sqlite3.Connection,
    order_id: str,
    target: OrderState,
    *,
    reason: str,
    now: datetime,
    expected: OrderState | None = None,
    manual_reset: bool = False,
    **changes: Any,
) -> OrderRecord:
    """Move an order to ``target``, validating against the state machine and auditing it.

    ``expected`` turns the update into a compare-and-set: if the order has moved since
    the caller last looked, :class:`StaleStateError` is raised and nothing is written.
    """
    unknown = set(changes) - _MUTABLE_COLUMNS
    if unknown:
        raise ValueError(f"Cannot update columns via transition: {sorted(unknown)}")

    order = require_order(conn, order_id)
    if expected is not None and order.state != expected:
        raise StaleStateError(order_id, expected, order.state)
    assert_transition(order.state, target, manual_reset=manual_reset)

    ts = to_db(now)
    columns: dict[str, Any] = {
        "state": target.value,
        "updated_at": ts,
        "state_changed_at": ts,
        **changes,
    }
    assignments = ", ".join(f"{name} = ?" for name in columns)
    cur = conn.execute(
        f"UPDATE orders SET {assignments} WHERE order_id = ? AND state = ?",  # noqa: S608
        (*columns.values(), order_id, order.state.value),
    )
    if cur.rowcount != 1:  # defensive CAS; unreachable under BEGIN IMMEDIATE
        raise StaleStateError(order_id, order.state, require_order(conn, order_id).state)
    insert_audit(conn, order_id, order.state, target, reason, now)
    return require_order(conn, order_id)


def record_error(conn: sqlite3.Connection, order_id: str, message: str, now: datetime) -> None:
    """Store an error on the order without changing its state."""
    conn.execute(
        "UPDATE orders SET last_error = ?, updated_at = ? WHERE order_id = ?",
        (message, to_db(now), order_id),
    )


# --- audit log ----------------------------------------------------------------------


def insert_audit(
    conn: sqlite3.Connection,
    order_id: str,
    previous: OrderState | None,
    new: OrderState,
    reason: str,
    now: datetime,
) -> None:
    conn.execute(
        """
        INSERT INTO audit_logs (order_id, previous_state, new_state, reason, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (order_id, previous.value if previous else None, new.value, reason, to_db(now)),
    )


def list_audit(conn: sqlite3.Connection, order_id: str) -> list[AuditEntry]:
    rows = conn.execute(
        "SELECT * FROM audit_logs WHERE order_id = ? ORDER BY id", (order_id,)
    ).fetchall()
    return [
        AuditEntry(
            previous_state=row["previous_state"],
            new_state=row["new_state"],
            reason=row["reason"],
            created_at=from_db(row["created_at"]),
        )
        for row in rows
    ]


# --- idempotency --------------------------------------------------------------------


def find_idempotency_record(
    conn: sqlite3.Connection, idempotency_key: str, event_id: str
) -> IdempotencyRecord | None:
    """Look up a prior delivery by header key *or* payload event id.

    Matching on either means a retry that drops (or adds) the header is still caught.
    """
    row = conn.execute(
        """
        SELECT idempotency_key, event_id, order_id, request_hash
          FROM idempotency_keys
         WHERE idempotency_key = ? OR event_id = ?
         LIMIT 1
        """,
        (idempotency_key, event_id),
    ).fetchone()
    return IdempotencyRecord(**dict(row)) if row else None


def insert_idempotency_record(
    conn: sqlite3.Connection,
    *,
    idempotency_key: str,
    event_id: str,
    order_id: str,
    request_hash: str,
    now: datetime,
) -> None:
    conn.execute(
        """
        INSERT INTO idempotency_keys (idempotency_key, event_id, order_id, request_hash,
                                      created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (idempotency_key, event_id, order_id, request_hash, to_db(now)),
    )


# --- dead letters -------------------------------------------------------------------


def _dead_letter_from_row(row: sqlite3.Row) -> DeadLetterView:
    return DeadLetterView(
        id=row["id"],
        order_id=row["order_id"],
        error_kind=row["error_kind"],
        error_code=row["error_code"],
        error_message=row["error_message"],
        attempts=row["attempts"],
        context=json.loads(row["context_json"]),
        created_at=from_db(row["created_at"]),
        resolved_at=from_db(row["resolved_at"]) if row["resolved_at"] else None,
    )


def insert_dead_letter(
    conn: sqlite3.Connection,
    *,
    order_id: str,
    error_kind: Literal["transient", "permanent"],
    error_code: str | None,
    error_message: str,
    attempts: int,
    context: dict[str, Any],
    now: datetime,
) -> None:
    conn.execute(
        """
        INSERT INTO dead_letters (order_id, error_kind, error_code, error_message, attempts,
                                  context_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            order_id,
            error_kind,
            error_code,
            error_message,
            attempts,
            json.dumps(context, sort_keys=True, default=str),
            to_db(now),
        ),
    )


def resolve_dead_letters(conn: sqlite3.Connection, order_id: str, now: datetime) -> int:
    cur = conn.execute(
        "UPDATE dead_letters SET resolved_at = ? WHERE order_id = ? AND resolved_at IS NULL",
        (to_db(now), order_id),
    )
    return cur.rowcount


def latest_dead_letter(conn: sqlite3.Connection, order_id: str) -> DeadLetterView | None:
    row = conn.execute(
        "SELECT * FROM dead_letters WHERE order_id = ? ORDER BY id DESC LIMIT 1", (order_id,)
    ).fetchone()
    return _dead_letter_from_row(row) if row else None


def list_dead_letters(
    conn: sqlite3.Connection, *, unresolved_only: bool = True
) -> list[DeadLetterView]:
    sql = "SELECT * FROM dead_letters"
    if unresolved_only:
        sql += " WHERE resolved_at IS NULL"
    rows = conn.execute(sql + " ORDER BY id").fetchall()
    return [_dead_letter_from_row(row) for row in rows]
