"""SQLite storage: schema and a thread-safe, context-managed transaction helper.

Design notes
------------
* One connection per :class:`Database`, opened with ``check_same_thread=False`` and
  guarded by a re-entrant lock. FastAPI runs sync endpoints and background tasks in a
  thread pool; serializing access in-process means we never race ourselves into
  ``OperationalError: database is locked``.
* Writes use ``BEGIN IMMEDIATE`` so the write lock is taken up front. Two *processes*
  (or two ``Database`` instances on the same file) therefore serialize on ``BEGIN``
  and wait up to ``busy_timeout`` instead of failing mid-transaction on lock upgrade.
* File databases use WAL so readers never block the writer.
* Money is stored as INTEGER cents, enforced with a ``typeof()`` CHECK constraint.
"""

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id          TEXT PRIMARY KEY,
    state             TEXT NOT NULL,
    financial_status  TEXT NOT NULL,
    currency          TEXT NOT NULL,
    total_cents       INTEGER NOT NULL
                      CHECK (typeof(total_cents) = 'integer' AND total_cents >= 0),
    payment_reference TEXT,
    line_items_json   TEXT NOT NULL,
    sync_attempts     INTEGER NOT NULL DEFAULT 0,
    last_error        TEXT,
    erp_reference     TEXT,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    state_changed_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_orders_state ON orders (state);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    event_id        TEXT NOT NULL UNIQUE,
    order_id        TEXT NOT NULL REFERENCES orders (order_id),
    request_hash    TEXT NOT NULL,
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id       TEXT NOT NULL REFERENCES orders (order_id),
    previous_state TEXT,
    new_state      TEXT NOT NULL,
    reason         TEXT NOT NULL,
    created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_audit_logs_order ON audit_logs (order_id, id);

CREATE TABLE IF NOT EXISTS dead_letters (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id      TEXT NOT NULL REFERENCES orders (order_id),
    error_kind    TEXT NOT NULL CHECK (error_kind IN ('transient', 'permanent')),
    error_code    TEXT,
    error_message TEXT NOT NULL,
    attempts      INTEGER NOT NULL,
    context_json  TEXT NOT NULL,
    created_at    TEXT NOT NULL,
    resolved_at   TEXT
);
CREATE INDEX IF NOT EXISTS ix_dead_letters_order ON dead_letters (order_id, id);
"""


class Database:
    """Owns a single SQLite connection and hands it out under a lock."""

    def __init__(self, path: str, *, busy_timeout_ms: int = 5000) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path,
            check_same_thread=False,
            isolation_level=None,  # we issue BEGIN/COMMIT ourselves
            timeout=busy_timeout_ms / 1000,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        if path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.executescript(SCHEMA)

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Run a block atomically: COMMIT on success, ROLLBACK on any exception."""
        with self._lock:
            if self._conn.in_transaction:
                raise RuntimeError("Nested transactions are not supported")
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        """Serialized access for read-only queries (autocommit)."""
        with self._lock:
            yield self._conn

    def close(self) -> None:
        """Close the underlying connection."""
        with self._lock:
            self._conn.close()
