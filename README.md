# order-reconciliation-engine

[![CI](https://github.com/roo6688/order-reconciliation-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/roo6688/order-reconciliation-engine/actions/workflows/ci.yml)

> Sanitized reference implementation demonstrating event-driven order synchronization, idempotency, and automated reconciliation patterns.

A small, zero-infrastructure FastAPI service that moves orders from a storefront
(simulated Shopify/Stripe) into an ERP/fulfillment system, and keeps the two in agreement
when things go wrong. Everything runs in-process on SQLite: clone, install, `pytest`.

## The problem

Storefront-to-ERP integrations fail in ways that rarely show up in a demo:

- **Webhooks are at-least-once.** Shopify, Stripe and friends redeliver on timeouts, on
  5xx responses, and sometimes for no visible reason. A naive handler creates duplicate
  orders, re-verifies payments and pushes the same order to fulfillment twice.
- **The ERP goes down.** It returns 503s during deploys, times out under load, and
  sometimes commits a write and then drops the response.
- **Some failures will never succeed.** An unknown SKU returns 422 on every attempt.
  Retrying it forever hides the problem and wastes the retry budget.
- **Systems drift silently.** An ERP record gets deleted or an amount gets edited by hand.
  No error is ever raised, so only a comparison between the two systems can catch it.

This repo shows one safeguard per failure mode, each small enough to read in one go.

## Architecture

```
app/
├── main.py           FastAPI app factory + lifespan (no import-time side effects)
├── container.py      Composition root; every collaborator is injectable
├── config.py         Settings from ORE_* environment variables
├── clock.py          Injectable clock + canonical UTC timestamp encoding
├── db.py             SQLite schema, locking, context-managed transactions
├── models.py         Pydantic v2 schemas (money is StrictInt cents)
├── state_machine.py  OrderState, ALLOWED_TRANSITIONS, InvalidStateTransitionError
├── repository.py     SQL access; compare-and-set transitions + audit log
├── ingestion.py      Idempotent webhook ingestion (single transaction)
├── worker.py         Payment verification, ERP sync, backoff retries, DLQ
├── reconciler.py     Storefront-vs-ERP drift detection and safe requeue
├── mock_erp.py       ERP stand-in: idempotent upsert + scriptable 503/timeout/422
├── mock_payments.py  Payment provider stand-in (records every call)
└── api/
    ├── webhooks.py   POST /webhooks/orders
    ├── orders.py     GET /orders/{id}, /orders/{id}/audit, POST /orders/{id}/reset, GET /dead-letters
    └── reconcile.py  POST /reconcile
tests/                82 tests, < 1 s, no real sleeps
```

### Order lifecycle

```mermaid
stateDiagram-v2
    [*] --> RECEIVED
    RECEIVED --> PAYMENT_VERIFIED
    PAYMENT_VERIFIED --> SYNCING_ERP
    SYNCING_ERP --> SYNCED
    SYNCING_ERP --> FAILED_RETRYING: transient (503 / timeout)
    FAILED_RETRYING --> SYNCING_ERP: after backoff
    SYNCING_ERP --> DEAD_LETTER: permanent (422)
    FAILED_RETRYING --> DEAD_LETTER: retries exhausted
    DEAD_LETTER --> PAYMENT_VERIFIED: manual reset only
    SYNCED --> PAYMENT_VERIFIED: manual reset only (drift repair)
```

`ALLOWED_TRANSITIONS` in [`app/state_machine.py`](app/state_machine.py) is the single
source of truth. Every write goes through `repository.transition()`, which:

1. rejects anything not in the map with `InvalidStateTransitionError` (for example
   `RECEIVED -> SYNCED`, or touching a `DEAD_LETTER` order without `manual_reset=True`);
2. optionally checks the caller's `expected` state (compare-and-set), raising
   `StaleStateError` if another actor moved the order first;
3. writes an `audit_logs` row (previous state, new state, reason, timestamp) in the same
   transaction.

### Happy path and failure handling

```mermaid
sequenceDiagram
    autonumber
    participant SF as Storefront
    participant API as POST /webhooks/orders
    participant DB as SQLite
    participant W as OrderWorker
    participant PSP as Payment provider
    participant ERP as ERP

    SF->>API: order event + X-Idempotency-Key
    API->>DB: BEGIN IMMEDIATE
    API->>DB: lookup key OR event_id
    alt already seen (same payload)
        API-->>SF: 200 OK {duplicate: true, order: current state}
    else key reused with a different payload
        API-->>SF: 409 Conflict
    else new event
        API->>DB: INSERT order (RECEIVED) + audit row + idempotency key
        API->>DB: COMMIT
        API-->>SF: 202 Accepted
        API-)W: background: process_order(id)
        W->>PSP: verify_payment(ref, amount_cents)
        W->>DB: RECEIVED → PAYMENT_VERIFIED
        loop attempt 1 … 1 + max_retries
            W->>DB: → SYNCING_ERP (compare-and-set)
            W->>ERP: create_order (idempotent on external_order_id)
            alt 2xx
                W->>DB: → SYNCED (erp_reference)
            else 503 / timeout
                W->>DB: → FAILED_RETRYING (last_error)
                W->>W: sleep(base · 2^(n-1), capped)
            else 422 or retries exhausted
                W->>DB: → DEAD_LETTER + dead_letters row (full context)
            end
        end
    end

    Note over API,ERP: Later, POST /reconcile compares paid orders with an ERP snapshot
```

## Failure modes, and why each safeguard is safe to retry

### 1. Duplicate webhooks

**Safeguard:** the `idempotency_keys` table. The key is the `X-Idempotency-Key` header,
falling back to the payload's `event_id`, and a lookup matches on *either*, so a retry
that drops or adds the header is still caught. The key, the order row and its first
audit row are written in **one `BEGIN IMMEDIATE` transaction**:

- There is no window in which the order exists without its key, which would let a retry
  create it again.
- There is no window in which the key exists without the order, which would make a retry
  silently drop the event.

A duplicate returns `200` with the order's *current* state and schedules nothing, so
payment verification and ERP pushes cannot run twice. If a key comes back with a
different payload (compared by SHA-256 of the validated body), the API returns `409`
instead of guessing which version is correct.

Providers also don't guarantee delivery order. A late `pending` event that arrives after
`paid` is recorded but never downgrades the order. A new event only schedules
processing if it actually changed the order. And because the payment check runs outside
any transaction, the worker re-reads the order before marking it `PAYMENT_VERIFIED`. If
a newer webhook changed the amount or payment reference in the meantime, the worker
stops and lets that newer event's own processing run verify the new terms. An order is
never advanced on a payment check for the wrong amount.

**Why retrying is safe:** the dedupe check and the write are serialized by SQLite's
write lock (and an in-process lock), so concurrent deliveries can't both win. This is
tested with 16 concurrent deliveries spread over 4 separate connections to one database
file.

### 2. Partial ERP outages

**Safeguard:** bounded exponential backoff, then a dead-letter queue.

- **Transient** failures (503, timeouts, unexpected exceptions) are retried up to
  `max_retries=3` times, with delays of `base · 2^(n-1)` capped at `max_delay`. Optional
  full jitter avoids synchronized retry storms after an outage.
- **Permanent** failures (422 invalid SKU) skip retries and go straight to `DEAD_LETTER`.
- Every dead letter stores the error kind, status code, attempt count and the exact ERP
  request in `dead_letters.context_json`. Operators can list dead letters with
  `GET /dead-letters`, fix the root cause, then `POST /orders/{id}/reset`.

**Why retrying is safe:** the ERP's create call is idempotent on `external_order_id`.
That matters most in the nastiest case, `TIMEOUT_AFTER_COMMIT`: the ERP *did* write the
order but the response was lost. The retry gets back the existing record instead of
creating a second one (`test_timeout_after_commit_is_safe_to_retry`).

Two more properties make retries safe:

- Each state change commits in its own short transaction. No database lock is held across
  an HTTP call or a backoff sleep.
- The move into `SYNCING_ERP` is a compare-and-set, so two workers racing on the same
  order can't both sync it. The loser gets `StaleStateError` and yields.

### 3. Silent drift

**Safeguard:** `POST /reconcile` compares every **paid** storefront order with a point-in-time
ERP snapshot and reports:

| Anomaly | Condition | Auto-requeue? |
|---|---|---|
| `MISSING_IN_ERP` | `SYNCED`/`DEAD_LETTER` and absent from ERP; or `RECEIVED`/`PAYMENT_VERIFIED` and absent for longer than the threshold | Yes, unless dead-lettered for a **permanent** error |
| `AMOUNT_MISMATCH` | Present in ERP with a different `total_cents` | **Never.** Money discrepancies need a human |
| `STUCK_IN_TRANSIT` | `SYNCING_ERP`/`FAILED_RETRYING` for longer than the threshold | **Never.** A live worker may still own it |

Orders younger than the threshold in a pre-sync or in-flight state are skipped, because
they're still moving through the pipeline. The report is report-only by default. With
`{"auto_requeue": true}`, safe items get a manual reset, which is audited as
`reconciliation auto-requeue: MISSING_IN_ERP`, and are then re-driven in the background.

**Why requeueing is safe:** the same ERP idempotency that protects retries protects
replays. If an order turns out to be in the ERP after all, the replay returns the
existing record. Requeue is limited to the one category where replaying can only help.

### Money

All amounts are integer minor units end to end:

- `StrictInt` in the API schema, so `19.99`, `4598.0` and `"4598"` are all rejected with 422.
- `INTEGER` with a `typeof() = 'integer'` CHECK constraint in SQLite.
- Plain `int` in the ERP contract.

No value is ever a `float`.

## Running it

Requires Python 3.11+.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
pytest -v
```

CI runs the same suite on Python 3.11–3.14, plus `ruff check`, `ruff format --check` and
`mypy app`.

The suite runs in well under 2 seconds. Backoff sleeps are injected (recorded, never
slept), the clock is a controllable fake, and each test gets a fresh in-memory database.
pytest is configured with `-p no:cacheprovider` and `filterwarnings = error`, so it
leaves no `.pytest_cache` behind and any warning fails the build.

Run the API locally:

```bash
uvicorn app.main:app --reload
# then open http://127.0.0.1:8000/docs
```

```bash
curl -X POST localhost:8000/webhooks/orders \
  -H 'Content-Type: application/json' -H 'X-Idempotency-Key: demo-1' \
  -d '{"event_id":"evt-1","order_id":"ord-1","financial_status":"paid","currency":"USD",
       "total_cents":4598,"payment_reference":"pi_123",
       "line_items":[{"sku":"SKU-TEE","quantity":2,"unit_price_cents":2299}]}'

curl localhost:8000/orders/ord-1/audit
curl -X POST localhost:8000/reconcile -H 'Content-Type: application/json' -d '{"auto_requeue": false}'
```

| Variable | Default | Meaning |
|---|---|---|
| `ORE_DATABASE_PATH` | `orders.db` | SQLite file (`:memory:` for ephemeral) |
| `ORE_MAX_RETRIES` | `3` | Retries after the first ERP attempt |
| `ORE_BASE_DELAY_SECONDS` | `0.5` | First backoff delay |
| `ORE_MAX_DELAY_SECONDS` | `8.0` | Backoff cap |
| `ORE_STUCK_THRESHOLD_SECONDS` | `900` | Age at which in-flight orders count as stuck |

## What changes in production

This repo is deliberately minimal. Moving it to production would mean:

- **A durable queue.** Here, work is scheduled with FastAPI `BackgroundTasks`, so a crash
  mid-retry leaves the order in `SYNCING_ERP`/`FAILED_RETRYING`, where reconciliation
  reports it as `STUCK_IN_TRANSIT`. In production, write a transactional outbox row in
  the ingestion transaction and drain it with a queue (SQS, Pub/Sub, a Postgres
  `SKIP LOCKED` worker) so restarts resume automatically.
- **Postgres instead of SQLite.** Use row-level locks (`SELECT … FOR UPDATE`) instead of a
  single serialized connection, plus a TTL job to prune old idempotency keys.
- **Signature verification.** Verify the webhook signature (for example, HMAC of the raw
  body) before parsing.
- **Paging.** Run reconciliation over paginated ERP exports, with a cursor and metrics
  per anomaly type.
- **Real clients.** Replace the mocks with real HTTP clients behind the same `ERPClient`
  and `PaymentGateway` protocols, with timeouts and circuit breakers.

## License

MIT. See [LICENSE](LICENSE).
