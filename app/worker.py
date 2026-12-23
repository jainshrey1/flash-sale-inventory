"""Transactional outbox worker; receipt output is local and deduplicable by task ID."""

from __future__ import annotations

import asyncio
import json
import logging
import os

import asyncpg

from app.config import settings

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("receipt-worker")


async def claim_receipt(pool: asyncpg.Pool) -> asyncpg.Record | None:
    async with pool.acquire() as connection:
        async with connection.transaction(isolation="read_committed"):
            row = await connection.fetchrow(
                """SELECT x.id AS task_id, x.order_id, o.ticket_id, o.buyer_id, o.event_id
                   FROM outbox AS x
                   JOIN orders AS o ON o.id = x.order_id
                   WHERE x.status = 'PENDING'
                      OR (x.status = 'PROCESSING' AND x.locked_until < now())
                   ORDER BY x.created_at, x.id
                   LIMIT 1
                   FOR UPDATE OF x SKIP LOCKED"""
            )
            if row is None:
                return None
            await connection.execute(
                """UPDATE outbox
                   SET status = 'PROCESSING', attempts = attempts + 1,
                       locked_until = now() + ($2 * interval '1 second')
                   WHERE id = $1""",
                row["task_id"],
                settings.outbox_lease_seconds,
            )
            return row


async def mark_delivered(pool: asyncpg.Pool, task_id) -> None:
    async with pool.acquire() as connection:
        await connection.execute(
            """UPDATE outbox
               SET status = 'DELIVERED', delivered_at = now(), locked_until = NULL
               WHERE id = $1""",
            task_id,
        )


async def process(pool: asyncpg.Pool, receipt: asyncpg.Record) -> None:
    # A real delivery adapter must treat task_id as its idempotency key.
    logger.info(
        "receipt %s",
        json.dumps(
            {
                "receipt_task_id": str(receipt["task_id"]),
                "order_id": str(receipt["order_id"]),
                "ticket_id": receipt["ticket_id"],
                "buyer_id": receipt["buyer_id"],
                "event_id": receipt["event_id"],
            }
        ),
    )
    await mark_delivered(pool, receipt["task_id"])


async def main() -> None:
    pool = await asyncpg.create_pool(
        dsn=settings.database_url, min_size=1, max_size=2, command_timeout=2
    )
    logger.info("receipt worker started")
    try:
        while True:
            try:
                receipt = await claim_receipt(pool)
                if receipt is None:
                    await asyncio.sleep(settings.outbox_poll_seconds)
                else:
                    await process(pool, receipt)
            except (asyncpg.PostgresError, TimeoutError):
                logger.exception("outbox processing failed")
                await asyncio.sleep(1)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
