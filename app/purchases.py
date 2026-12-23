"""Transactional ticket purchase and idempotency operations."""

from __future__ import annotations

import asyncio
import random
import uuid
from dataclasses import dataclass
from typing import Any

import asyncpg

from app.config import Settings


class EventNotFound(Exception):
    pass


class SaleNotOpen(Exception):
    pass


class KeyConflict(Exception):
    pass


class RetryableAllocation(Exception):
    pass


class StillPending(Exception):
    pass


@dataclass(frozen=True, slots=True)
class PurchaseResult:
    status: str
    request_id: str
    order_id: str | None = None
    ticket_id: int | None = None
    replayed: bool = False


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

HAS_AVAILABLE_TICKET = """
SELECT EXISTS (
    SELECT 1 FROM tickets
    WHERE event_id = $1 AND state = 'AVAILABLE'
)
"""


class PurchaseService:
    def __init__(self, pool: asyncpg.Pool, settings: Settings) -> None:
        self.pool = pool
        self.settings = settings

    async def purchase(
        self, event_id: str, buyer_id: str, idempotency_key: str
    ) -> PurchaseResult:
        for attempt in range(self.settings.max_allocation_retries + 1):
            try:
                return await self._purchase_once(event_id, buyer_id, idempotency_key)
            except RetryableAllocation:
                if attempt >= self.settings.max_allocation_retries:
                    raise
                await asyncio.sleep(random.uniform(0.01, 0.04) * (2**attempt))
        raise AssertionError("unreachable")

    async def _purchase_once(
        self, event_id: str, buyer_id: str, idempotency_key: str
    ) -> PurchaseResult:
        async with self.pool.acquire(
            timeout=self.settings.db_acquire_timeout_seconds
        ) as connection:
            async with connection.transaction(isolation="read_committed"):
                request_id = uuid.uuid4()
                inserted = await connection.fetchval(
                    INSERT_REQUEST, request_id, buyer_id, idempotency_key, event_id
                )
                if inserted is None:
                    # This is a new statement so READ COMMITTED sees the winner
                    # after ON CONFLICT waited for a concurrent transaction.
                    previous = await connection.fetchrow(
                        GET_REQUEST, buyer_id, idempotency_key
                    )
                    if previous is None:
                        raise RetryableAllocation("request conflict not visible yet")
                    if previous["event_id"] != event_id:
                        raise KeyConflict
                    if previous["status"] == "PENDING":
                        raise StillPending
                    return PurchaseResult(
                        status=previous["status"],
                        request_id=str(previous["request_id"]),
                        order_id=(str(previous["order_id"]) if previous["order_id"] else None),
                        ticket_id=previous["ticket_id"],
                        replayed=True,
                    )

                event_is_open = await connection.fetchval(
                    "SELECT opens_at <= now() FROM events WHERE id = $1", event_id
                )
                if event_is_open is None:
                    raise EventNotFound
                if not event_is_open:
                    raise SaleNotOpen

                ticket_id = await connection.fetchval(CLAIM_TICKET, event_id)
                if ticket_id is None:
                    # SKIP LOCKED can skip a ticket whose owner's transaction
                    # may still roll back. Distinguish that from a true sellout.
                    available = await connection.fetchval(HAS_AVAILABLE_TICKET, event_id)
                    if available:
                        raise RetryableAllocation("available ticket is currently locked")
                    await connection.execute(
                        "UPDATE purchase_requests SET status = 'SOLD_OUT' WHERE request_id = $1",
                        request_id,
                    )
                    return PurchaseResult(status="SOLD_OUT", request_id=str(request_id))

                order_id = uuid.uuid4()
                outbox_id = uuid.uuid4()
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
                    outbox_id,
                    order_id,
                )
                return PurchaseResult(
                    status="CONFIRMED",
                    request_id=str(request_id),
                    order_id=str(order_id),
                    ticket_id=ticket_id,
                )

    async def get_order(self, order_id: uuid.UUID, buyer_id: str) -> dict[str, Any] | None:
        async with self.pool.acquire(
            timeout=self.settings.db_acquire_timeout_seconds
        ) as connection:
            row = await connection.fetchrow(
                """SELECT id, event_id, ticket_id, created_at FROM orders
                   WHERE id = $1 AND buyer_id = $2""",
                order_id,
                buyer_id,
            )
        return dict(row) if row else None

    async def get_request(
        self, buyer_id: str, idempotency_key: str
    ) -> PurchaseResult | None:
        async with self.pool.acquire(
            timeout=self.settings.db_acquire_timeout_seconds
        ) as connection:
            row = await connection.fetchrow(GET_REQUEST, buyer_id, idempotency_key)
        if row is None:
            return None
        return PurchaseResult(
            status=row["status"],
            request_id=str(row["request_id"]),
            order_id=str(row["order_id"]) if row["order_id"] else None,
            ticket_id=row["ticket_id"],
            replayed=True,
        )
