# Concert ticket flash sale: local architecture

## Goal

Confirm 10,000 distinct one-ticket orders within three seconds of opening the sale, or about 3,334 successful purchases per second. The target must be measured on the machine and database where the application runs; this project makes no throughput claim before the benchmark is run.

The first version uses general admission and simulated payment. An order is counted only after PostgreSQL commits the sale and the buyer receives the order ID. A receipt may be delivered later by the outbox worker.

## Components

```mermaid
flowchart LR
  B[Buyer or Locust] -->|HTTP| A[FastAPI + Uvicorn workers]
  A -->|asyncpg pooled connections| P[(PostgreSQL)]
  P -->|committed receipt task| W[Python outbox worker]
  W --> R[Local receipt output]
```

- **FastAPI/Uvicorn** serves the purchase page and API. Four Uvicorn workers are configured in Docker Compose. Each process reuses an asyncpg pool (up to 10 connections by default) and bounds request waiting.
- **PostgreSQL** is the final allocation authority. Tickets are individual rows, pre-created before the sale. A buyer claims one row using a short `READ COMMITTED` transaction and `FOR UPDATE SKIP LOCKED`; there is no global remaining-ticket counter and no table-wide lock.
- **Purchase request records** deduplicate retries with a unique `(buyer_id, idempotency_key)` constraint. The result, order, ticket transition, and outbox task commit together.
- **Outbox worker** claims receipt tasks using `FOR UPDATE SKIP LOCKED` and emits local receipt output. A real delivery adapter should use the outbox task ID as its idempotency key.
- **Locust** generates distinct buyers and request keys, retries transient failures with the same key, and records distinct confirmed order IDs.

Redis is not used for allocation. It can be added later for rate limits or cached availability, but PostgreSQL remains authoritative.

## Tables and invariants

`sql/schema.sql` creates:

- `events(id, opens_at)` for the sale opening time.
- `tickets(id, event_id, state)` where `state` is `AVAILABLE` or `SOLD`.
- `purchase_requests(request_id, buyer_id, idempotency_key, event_id, status)` with a unique buyer/key pair.
- `orders(id, request_id, ticket_id, buyer_id, event_id)` with unique `request_id` and unique `ticket_id`.
- `outbox(id, order_id, status, attempts, locked_until, delivered_at)` with one receipt task per order.

A partial index on `(event_id, id) WHERE state = 'AVAILABLE'` makes the claim query scan only sellable ticket rows. The key invariant is enforced by the transaction and unique constraints: a ticket can be assigned to at most one order, and each successful request has exactly one ticket.

## Purchase transaction

1. Validate event and buyer/request headers. The client repeats the same `Idempotency-Key` after a timeout.
2. Begin a PostgreSQL `READ COMMITTED` transaction.
3. Insert the purchase request with `ON CONFLICT DO NOTHING RETURNING request_id`. If another transaction owns the same buyer/key, the unique constraint makes this insert wait. A subsequent statement reads the committed result and returns the original order, or rejects reuse of the key for another event.
4. Confirm the event exists and is open according to database time.
5. Select and mark one available ticket in one statement using `FOR UPDATE SKIP LOCKED`. Other buyers can claim other ticket rows concurrently.
6. If no ticket was returned, run a separate `SELECT EXISTS` at `READ COMMITTED`. If an available row is visible, a concurrent buyer may still roll back, so roll back and retry with randomized backoff (up to three retries). If none is visible, save `SOLD_OUT` for this request key and commit.
7. If a ticket was claimed, insert the order, mark the purchase request confirmed, write its outbox task, and commit before returning the order and ticket IDs.

Any failure before commit rolls back the request key, ticket state change, order, and outbox task together. If the response is lost after commit, retrying the same key returns the original order. Database/pool errors return `503` with an instruction to retry using that same key.

## API

- `GET /health` checks PostgreSQL readiness.
- `GET /events/{id}/availability` reads the available count without reserving a ticket.
- `POST /events/{id}/purchases` buys one ticket. Required headers: `X-Buyer-ID` and `Idempotency-Key`.
- `GET /orders/{id}` returns an order owned by the supplied `X-Buyer-ID`.
- `GET /purchase-requests/{key}` recovers the result for the supplied buyer and key.
- `GET /` serves a small local purchase page. Its buyer ID is browser-generated and is not authentication.

Responses: `201` new confirmed order, `200` matching replay, `409` sold out or key conflict, `400` invalid input, `404` missing event/order, `503` unavailable or exhausted request capacity. The local demo uses a caller-supplied buyer header; a real system must replace that with authenticated identity.

## Local setup and seed

Docker Compose starts PostgreSQL, four API workers, and one receipt worker. On an empty PostgreSQL volume, `sql/schema.sql` and `sql/seed.sql` run automatically. The seed creates `concert-2026`, opened immediately, with exactly 10,000 available ticket rows. PostgreSQL data persists in the `postgres-data` volume.

Initialization scripts run only when the data volume is first created. To intentionally reset local demo data, stop the stack and remove its local volume with `docker compose down -v`, then start it again. This destroys local database state.

## Tests and performance acceptance

The integration tests use PostgreSQL, not mocks:

- 1 ticket and 1,000 competing buyers results in exactly one sold ticket and one order.
- 100 identical concurrent requests result in one order ID.
- Reusing one buyer/key for a different event is rejected.
- A sold-out result is replayed for its original key.

Run the Locust test with a fresh event and exactly 10,000 available tickets. Count distinct confirmed order IDs and stop the clock when the 10,000th is received. Record elapsed time, attempts, sold-out and busy responses, p50/p95/p99 latency, pool waits, lock waits, CPU, and disk usage. Repeat with 20,000, 50,000, and 100,000 attempts; orders must never exceed 10,000. The local seeded event must be reset before a fresh full-sale benchmark.

The database is configured with `fsync=on` and `synchronous_commit=on`; place its volume on SSD storage when available. These are local starting settings, not production tuning.

### Observed local benchmark

On the first Docker Desktop run (10,000 Locust users spawned at 10,000 users/second with a 10-second run limit), Locust spawned all users but completed 2,355 HTTP purchase calls and received 2,180 distinct confirmed order IDs. The reported median response time was 4.1 seconds. This did not meet the 10,000 confirmations within three seconds target. Hardware details were not captured, so profile the API, client generator, database, pool waits, and disk before drawing a capacity conclusion. Expected 503 retry responses are marked as expected by the Locust script; the distinct confirmation count is the acceptance metric.

## Limits and production work

Payment is simulated, there is no hold or expiry workflow, and the receipt worker writes to local logs. The `X-Buyer-ID` header is not secure authentication. Before a real sale, add authenticated buyer identity, edge/WAF controls, operator inventory provisioning, a real idempotent receipt adapter, payment saga and compensation, backup/failover procedures, and reconciliation. The outbox may redeliver after a worker crash, so the external delivery side must deduplicate by outbox task ID.
