# Flash-sale ticket inventory

## Problem and success criteria

Sell 10,000 concert tickets in three seconds without overselling or taking a table-wide lock on every purchase. The target rate is about 3,334 confirmed purchases per second. This design assumes general admission and one ticket per purchase. A purchase counts as confirmed only after PostgreSQL commits the ticket assignment and the buyer receives its order ID.

The design must preserve these invariants:

1. No ticket is assigned to more than one order.
2. A successful purchase assigns exactly one ticket.
3. Retrying one logical request never creates a second order.
4. A failed or rolled-back purchase leaves its ticket available.
5. A response is sent only after the database commit succeeds.

## Architecture

```mermaid
flowchart LR
  B[Buyers / load generators] --> E[CDN, WAF, waiting room]
  E --> A[Stateless Python API instances]
  A -->|async pooled SQL| P[(PostgreSQL primary)]
  P -->|committed outbox rows| W[Receipt workers]
  W --> R[Receipt delivery]
  O[Metrics and alerts] -.-> A
  O -.-> P
  O -.-> W
```

PostgreSQL is the final allocation authority. It stores one row per ticket. Each purchase locks and changes one available ticket row inside a short transaction. `FOR UPDATE SKIP LOCKED` lets concurrent buyers skip ticket rows another transaction currently owns and claim different rows. A partial index keeps the claim query focused on available inventory.

The API is stateless and runs in multiple Python worker processes. Each process reuses a bounded async database connection pool. An edge waiting room, bot controls, and rate limits smooth the opening burst and protect the database and downstream receipt service. Redis may later support rate limiting or cached availability, but it must not decide whether a ticket is sold.

## Data model

### `events`

- `id` primary key
- `opens_at` timestamp checked against database time

### `tickets`

- `id` primary key
- `event_id` foreign key to `events`
- `state` constrained to `AVAILABLE` or `SOLD`
- Partial index: `(event_id, id) WHERE state = 'AVAILABLE'`

Provision exactly 10,000 ticket rows before opening the sale. Do not create inventory lazily during purchase traffic.

### `purchase_requests`

- `request_id` primary key
- `buyer_id`, `idempotency_key`, `event_id`, stored request details
- `status`: `PENDING`, `CONFIRMED`, or `SOLD_OUT`
- Unique constraint on `(buyer_id, idempotency_key)`

The event and request details let the service detect a key reused for a different purchase and replay the original outcome.

### `orders`

- `id` primary key
- `request_id` unique foreign key to `purchase_requests`
- `ticket_id` unique foreign key to `tickets`
- `buyer_id`, `event_id`, `created_at`

The unique ticket constraint is a final defense against duplicate assignment.

### `outbox`

- `id` primary key, used as the receipt delivery idempotency key
- `order_id` unique foreign key to `orders`
- `status`, `attempts`, `locked_until`, `delivered_at`, `last_error`

Writing the receipt task in the purchase transaction prevents a committed order from losing its receipt work.

## Purchase transaction

Use PostgreSQL `READ COMMITTED`. Keep allocation, the request result, the order, and its receipt task in one transaction. The ticket claim is a single database statement:

```sql
WITH selected_ticket AS (
    SELECT id
    FROM tickets
    WHERE event_id = $1 AND state = 'AVAILABLE'
    ORDER BY id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE tickets AS t
SET state = 'SOLD'
FROM selected_ticket AS s
WHERE t.id = s.id
RETURNING t.id;
```

Purchase sequence:

1. Authenticate the buyer; validate the event, opening time, and request headers. The client supplies an `Idempotency-Key` and retains it for retries.
2. Begin a transaction. Insert `(buyer_id, idempotency_key, event_id, details)` with `ON CONFLICT DO NOTHING RETURNING request_id`.
3. If the insert conflicts, read the existing request in a new statement. `READ COMMITTED` gives this statement a fresh snapshot after a concurrent insert commits. Return its original order for a matching request, or reject a key reused with different details.
4. Check that the event exists and is open using database time.
5. Claim one available ticket using the SQL above. Other transactions may claim different rows without waiting on a table lock.
6. If no ticket is returned, run a separate `SELECT EXISTS` for an available ticket. If one is visible, a buyer may hold it in a transaction that can still roll back: roll back this attempt and retry the same key after randomized backoff. Allow at most three allocation retries or stop at the request deadline. If no ticket is visible, persist `SOLD_OUT` for this request key and commit.
7. On success, insert the order, mark the purchase request `CONFIRMED`, insert its outbox task, and commit.
8. Only after commit, return `201` with the order and ticket IDs. A retry with the same key returns `200` and those original IDs.

The initial idempotency insert and later ticket update commit or roll back together. If the server loses its connection during commit, the client retries with the same key: the unique constraint and stored result reveal whether the purchase committed. A different key is a new purchase attempt.

## API contract

- `POST /events/{event_id}/purchases` — purchase one ticket. Requires authenticated buyer identity and `Idempotency-Key`.
- `GET /orders/{order_id}` — read an order owned by the authenticated buyer.
- `GET /purchase-requests/{key}` — recover the outcome after a timeout.
- `GET /events/{event_id}/availability` — display an approximate current count without reserving inventory.
- `GET /health` — readiness check including database connectivity.

Responses:

- `201 Created`: a new order committed; includes order and ticket IDs.
- `200 OK`: a matching request was replayed; returns the original IDs.
- `409 Conflict`: sold out or idempotency key reused with different details.
- `400 Bad Request`: invalid input.
- `404 Not Found`: missing event or buyer-owned order.
- `503 Service Unavailable`: pool exhausted, database unavailable, or transient allocation contention. The client retries with the same key and bounded backoff.

Availability is informational and can change immediately. The purchase transaction is the only source of truth.

## Outbox and receipt delivery

The worker polls undelivered outbox rows with `FOR UPDATE SKIP LOCKED`, claims a row with a short lease, then delivers a receipt outside the purchase transaction. It marks the task delivered after the delivery adapter accepts it. If a worker crashes, an expired lease makes the task available for another worker. Delivery can repeat if a worker crashes after sending but before marking delivered, so the external adapter must deduplicate on outbox task ID.

The first release can simulate payment and write a receipt to a local output sink. Real payment requires a separate saga: persist a `HELD` ticket and expiry, authorize payment, then conditionally confirm or return an expired hold to `AVAILABLE`. Late payment must be reconciled or refunded; it must never assign a ticket another buyer already owns.

## Failure handling and durability

- **API process crash before commit:** PostgreSQL rolls back the transaction and keeps the ticket available.
- **API crash after commit or lost response:** the same idempotency key returns the committed order.
- **Database unavailable or pool busy:** fail closed with `503`; do not sell from a local counter or cache.
- **Temporary ticket lock contention:** check availability in a new statement, roll back and retry the same request key with jitter, up to three times/deadline.
- **True sellout:** store the `SOLD_OUT` result for that key so the outcome is stable on replay.
- **Receipt worker outage:** orders remain committed and outbox work remains pending; alert on outbox age and retry.
- **Database failover:** use durable WAL, backups, and a tested recovery procedure. Configure `fsync` and `synchronous_commit` for acknowledged commit durability. Reconcile orders, ticket state, request records, and outbox before resuming after uncertain recovery.

## Capacity and connection plan

Start with four API worker processes and a pool of up to ten connections per process, plus separate worker and monitoring capacity. This is a 40-connection API budget, not a throughput guarantee. Bound the number of requests waiting for a connection; use a waiting room to shape large bursts instead of allowing an unbounded in-process queue. Use short transaction timeouts and randomized retries.

Measure the system with 10,000 distinct buyers released together. Record time to the 10,000th distinct confirmed order ID, p50/p95/p99 response latency, attempts, retries, sellouts, `503`s, pool waits, lock waits, CPU, and disk use. Repeat at 20,000, 50,000, and 100,000 purchase attempts. The full-sale acceptance conditions are:

1. Exactly 10,000 tickets are `SOLD`.
2. Exactly 10,000 orders exist and each has one unique ticket.
3. Exactly 10,000 distinct confirmed order IDs reached buyers within three seconds of sale opening.
4. Identical requests produce one order ID; a lost response followed by a same-key retry recovers that order.
5. One ticket with 1,000 competing buyers creates exactly one order; an aborted claimant allows another buyer to succeed.

Run each benchmark against a fresh event with 10,000 tickets and warm API clients and connection pools before releasing buyers. Keep synchronous commits enabled. If the target is missed, profile the generator separately from the API/database, inspect pool and lock waits, and tune based on evidence. Do not present a capacity claim without the measured hardware and run results.

The command-line database benchmark on the available Docker Desktop environment confirmed 10,000 distinct orders with no oversell in 10.31 seconds (970 confirmed orders/second, p50 5.26 seconds, p95 9.58 seconds). It did **not** meet the three-second target. This is a baseline for this environment, not a capacity claim; the API layer, production machine, and hardware tuning still need separate measurement.

The implementation scripts also passed a 1,000-buyer race for one ticket (one confirmed, 999 sold out, zero errors) and seven edge checks: concurrent same-key replay, different-event key conflict, same key from different buyers, unknown event, stable sold-out replay, rollback recovery, and closed-sale rollback. These checks validate database transaction behavior, not API/authentication, worker delivery, or production failover behavior.

## Observability

Track purchase outcomes (`CONFIRMED`, `SOLD_OUT`, replay, conflict, retry, `503`), request latency, DB pool acquisition time, transaction duration, ticket-claim duration, active connections, lock waits, query plan, outbox depth/oldest age, worker retries, and reconciliation counts. Alert on any duplicate ticket assignment, order/ticket mismatch, sustained pool saturation, increasing outbox age, database failover, or inventory reconciliation difference.

## Rollout

1. Create tables, constraints, and the partial available-ticket index.
2. Provision the event and exactly 10,000 tickets; verify the count and state before opening.
3. Validate API idempotency and run the one-ticket race and duplicate-request tests against real PostgreSQL.
4. Run the full load scenarios on the intended machine and database storage; tune pool size and waiting-room limits.
5. Start receipt workers and repeat the benchmark with outbox processing active.
6. Open the sale only after reconciliation, durability, and capacity checks pass.

## Implementation artifacts

The repository includes the database schema and seed, plus command-line purchase and verification scripts. The implementation runs the allocation transaction directly against PostgreSQL; there is no HTTP server or purchase UI in this submission. `scripts/purchase.py` implements one idempotent purchase, `scripts/verify_race.py` checks one-ticket contention, `scripts/check_edge_cases.py` exercises retry and conflict cases, and `scripts/run_sale.py` measures a full 10,000-ticket database run.

## Security and scope

Buyer identity must come from authentication, not a client-controlled ID header. Apply WAF/bot controls, per-buyer purchase limits, TLS, database least-privilege roles, secrets management, and audit logging. The first version is one event, one ticket per order, general admission, and simulated payment. Seat selection, payment holds, refunds, multi-region active-active writes, and the purchase interface are outside this design.
