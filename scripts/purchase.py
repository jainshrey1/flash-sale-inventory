"""Atomic PostgreSQL purchase implementation and one-purchase CLI."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import uuid
from dataclasses import asdict, dataclass

import asyncpg

CLAIM_TICKET = """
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
RETURNING t.id
"""

INSERT_REQUEST = """
INSERT INTO purchase_requests (request_id, buyer_id, idempotency_key, event_id)
VALUES ($1, $2, $3, $4)
ON CONFLICT (buyer_id, idempotency_key) DO NOTHING
RETURNING request_id
"""

GET_REQUEST = """
SELECT pr.request_id, pr.event_id, pr.status, o.id AS order_id, o.ticket_id
FROM purchase_requests AS pr
LEFT JOIN orders AS o ON o.request_id = pr.request_id
WHERE pr.buyer_id = $1 AND pr.idempotency_key = $2
"""


class SoldOut(Exception):
    pass


class KeyConflict(Exception):
    pass


class RetryableAllocation(Exception):
    pass


@dataclass(frozen=True, slots=True)
class PurchaseResult:
    status: str
    request_id: str
    order_id: str | None = None
    ticket_id: int | None = None
    replayed: bool = False


async def purchase(
    pool: asyncpg.Pool,
    event_id: str,
    buyer_id: str,
    idempotency_key: str,
    *,
    max_retries: int = 3,
) -> PurchaseResult:
    """Commit one ticket, request result, order, and receipt task atomically."""
    for attempt in range(max_retries + 1):
        try:
            return await _purchase_once(pool, event_id, buyer_id, idempotency_key)
        except RetryableAllocation:
            if attempt >= max_retries:
                raise
            await asyncio.sleep(random.uniform(0.01, 0.04) * (2**attempt))
        except asyncpg.ForeignKeyViolationError as error:
            async with pool.acquire() as connection:
                exists = await connection.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM events WHERE id = $1)", event_id
                )
            if not exists:
                raise ValueError(f"event does not exist: {event_id}") from error
            raise
    raise AssertionError("unreachable")


async def _purchase_once(
    pool: asyncpg.Pool, event_id: str, buyer_id: str, idempotency_key: str
) -> PurchaseResult:
    async with pool.acquire() as connection:
        async with connection.transaction(isolation="read_committed"):
            request_id = uuid.uuid4()
            inserted = await connection.fetchval(
                INSERT_REQUEST, request_id, buyer_id, idempotency_key, event_id
            )
            if inserted is None:
                # A separate READ COMMITTED statement sees a competing request
                # after its unique-key insert commits.
                previous = await connection.fetchrow(
                    GET_REQUEST, buyer_id, idempotency_key
                )
                if previous is None:
                    raise RetryableAllocation("conflicting request not visible")
                if previous["event_id"] != event_id:
                    raise KeyConflict
                if previous["status"] == "PENDING":
                    raise RetryableAllocation("original request is still pending")
                return PurchaseResult(
                    status=previous["status"],
                    request_id=str(previous["request_id"]),
                    order_id=str(previous["order_id"]) if previous["order_id"] else None,
                    ticket_id=previous["ticket_id"],
                    replayed=True,
                )

            event_open = await connection.fetchval(
                "SELECT opens_at <= now() FROM events WHERE id = $1", event_id
            )
            if event_open is None:
                raise ValueError(f"event does not exist: {event_id}")
            if not event_open:
                raise ValueError(f"sale has not opened: {event_id}")

            ticket_id = await connection.fetchval(CLAIM_TICKET, event_id)
            if ticket_id is None:
                # SKIP LOCKED may have skipped the last ticket while its owner
                # is still in a transaction that could roll back.
                still_available = await connection.fetchval(
                    """SELECT EXISTS (
                           SELECT 1 FROM tickets
                           WHERE event_id = $1 AND state = 'AVAILABLE'
                       )""",
                    event_id,
                )
                if still_available:
                    raise RetryableAllocation("available ticket is currently locked")
                await connection.execute(
                    "UPDATE purchase_requests SET status = 'SOLD_OUT' WHERE request_id = $1",
                    request_id,
                )
                return PurchaseResult(status="SOLD_OUT", request_id=str(request_id))

            order_id = uuid.uuid4()
            await connection.execute(
                """INSERT INTO orders (id, request_id, ticket_id, buyer_id, event_id)
                   VALUES ($1, $2, $3, $4, $5)""",
                order_id,
                request_id,
                ticket_id,
                buyer_id,
                event_id,
            )
            await connection.execute(
                "UPDATE purchase_requests SET status = 'CONFIRMED' WHERE request_id = $1",
                request_id,
            )
            await connection.execute(
                "INSERT INTO outbox (id, order_id) VALUES ($1, $2)",
                uuid.uuid4(),
                order_id,
            )
            return PurchaseResult(
                status="CONFIRMED",
                request_id=str(request_id),
                order_id=str(order_id),
                ticket_id=ticket_id,
            )


async def main() -> None:
    parser = argparse.ArgumentParser(description="Buy one concert ticket transactionally")
    parser.add_argument("--event-id", default="concert-2026")
    parser.add_argument("--buyer-id", required=True)
    parser.add_argument("--idempotency-key", required=True)
    args = parser.parse_args()
    pool = await asyncpg.create_pool(
        os.getenv(
            "DATABASE_URL",
            "postgresql://flashsale:local-dev-password@127.0.0.1:5432/flashsale",
        ),
        min_size=1,
        max_size=10,
        command_timeout=3,
    )
    try:
        result = await purchase(
            pool, args.event_id, args.buyer_id, args.idempotency_key
        )
        print(json.dumps(asdict(result)))
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
