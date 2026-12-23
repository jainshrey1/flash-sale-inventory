"""Exercise idempotency, sellout, sale opening, and rollback edge cases."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from collections import Counter

import asyncpg

from scripts.purchase import KeyConflict, PurchaseResult, RetryableAllocation, purchase


def dsn() -> str:
    return os.getenv(
        "DATABASE_URL",
        "postgresql://flashsale:local-dev-password@127.0.0.1:5432/flashsale",
    )


async def create_event(pool: asyncpg.Pool, tickets: int = 0, *, opens_in_future=False) -> str:
    event_id = f"edge-{uuid.uuid4().hex[:18]}"
    async with pool.acquire() as connection:
        async with connection.transaction():
            await connection.execute(
                """INSERT INTO events (id, opens_at) VALUES (
                       $1,
                       CASE WHEN $2 THEN now() + interval '1 hour'
                            ELSE now() - interval '1 minute' END
                   )""",
                event_id,
                opens_in_future,
            )
            if tickets:
                await connection.execute(
                    "INSERT INTO tickets (event_id, state) SELECT $1, 'AVAILABLE' FROM generate_series(1, $2)",
                    event_id,
                    tickets,
                )
    return event_id


async def cleanup_event(pool: asyncpg.Pool, event_id: str) -> None:
    async with pool.acquire() as connection:
        await connection.execute(
            "DELETE FROM outbox WHERE order_id IN (SELECT id FROM orders WHERE event_id = $1)",
            event_id,
        )
        await connection.execute("DELETE FROM orders WHERE event_id = $1", event_id)
        await connection.execute(
            "DELETE FROM purchase_requests WHERE event_id = $1", event_id
        )
        await connection.execute("DELETE FROM tickets WHERE event_id = $1", event_id)
        await connection.execute("DELETE FROM events WHERE id = $1", event_id)


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duplicate-requests", type=int, default=100)
    args = parser.parse_args()
    pool = await asyncpg.create_pool(dsn(), min_size=1, max_size=50)
    event_ids: list[str] = []
    checks: dict[str, bool] = {}
    try:
        # A lost response followed by many identical retries must resolve to
        # the one committed order and one outbox task.
        event_id = await create_event(pool, tickets=1)
        event_ids.append(event_id)
        key = f"duplicate-{uuid.uuid4().hex}"
        duplicate_results = await asyncio.gather(
            *(
                purchase(pool, event_id, "same-buyer", key)
                for _ in range(args.duplicate_requests)
            ),
            return_exceptions=True,
        )
        successful = [
            result
            for result in duplicate_results
            if isinstance(result, PurchaseResult)
        ]
        order_ids = {result.order_id for result in successful}
        request_ids = {result.request_id for result in successful}
        async with pool.acquire() as connection:
            order_count = await connection.fetchval(
                "SELECT count(*) FROM orders WHERE event_id = $1", event_id
            )
            outbox_count = await connection.fetchval(
                """SELECT count(*) FROM outbox x JOIN orders o ON o.id = x.order_id
                   WHERE o.event_id = $1""",
                event_id,
            )
        checks["same-key concurrent replay creates one order and outbox"] = (
            len(successful) == args.duplicate_requests
            and len(order_ids) == len(request_ids) == order_count == outbox_count == 1
        )

        # A buyer/key pair cannot be reused to purchase from another event.
        first_event = await create_event(pool, tickets=1)
        second_event = await create_event(pool, tickets=1)
        event_ids.extend([first_event, second_event])
        conflict_key = f"conflict-{uuid.uuid4().hex}"
        await purchase(pool, first_event, "conflict-buyer", conflict_key)
        try:
            await purchase(pool, second_event, "conflict-buyer", conflict_key)
        except KeyConflict:
            checks["same buyer/key with different event is rejected"] = True
        else:
            checks["same buyer/key with different event is rejected"] = False

        # The buyer is part of the uniqueness scope: separate buyers may use
        # the same opaque key and still receive separate tickets.
        two_buyer_event = await create_event(pool, tickets=2)
        event_ids.append(two_buyer_event)
        shared_key = f"shared-{uuid.uuid4().hex}"
        buyer_a, buyer_b = await asyncio.gather(
            purchase(pool, two_buyer_event, "buyer-a", shared_key),
            purchase(pool, two_buyer_event, "buyer-b", shared_key),
        )
        checks["same key from different buyers creates separate orders"] = (
            buyer_a.status == buyer_b.status == "CONFIRMED"
            and buyer_a.order_id != buyer_b.order_id
            and buyer_a.ticket_id != buyer_b.ticket_id
        )

        # A nonexistent event must fail without creating a request or order.
        missing_event = f"missing-{uuid.uuid4().hex}"
        try:
            await purchase(pool, missing_event, "missing-buyer", f"missing-{uuid.uuid4().hex}")
        except ValueError as error:
            checks["unknown event is rejected"] = "does not exist" in str(error)
        else:
            checks["unknown event is rejected"] = False

        # Sold-out outcomes are stable on replay, even if inventory is later
        # replenished by an operator.
        sold_out_event = await create_event(pool)
        event_ids.append(sold_out_event)
        sold_key = f"sold-{uuid.uuid4().hex}"
        first = await purchase(pool, sold_out_event, "sold-buyer", sold_key)
        async with pool.acquire() as connection:
            await connection.execute(
                "INSERT INTO tickets (event_id, state) VALUES ($1, 'AVAILABLE')",
                sold_out_event,
            )
        replay = await purchase(pool, sold_out_event, "sold-buyer", sold_key)
        async with pool.acquire() as connection:
            remaining = await connection.fetchval(
                "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'AVAILABLE'",
                sold_out_event,
            )
        checks["sold-out replay does not claim later inventory"] = (
            first.status == replay.status == "SOLD_OUT"
            and replay.replayed
            and first.request_id == replay.request_id
            and remaining == 1
        )

        # If SKIP LOCKED skips a ticket held by a transaction that later rolls
        # back, retrying the same request key can still claim that ticket.
        rollback_event = await create_event(pool, tickets=1)
        event_ids.append(rollback_event)
        buyer_id = "rollback-buyer"
        rollback_key = f"rollback-{uuid.uuid4().hex}"
        retry_exhausted = False
        async with pool.acquire() as holder:
            transaction = holder.transaction()
            await transaction.start()
            await holder.fetchval(
                "SELECT id FROM tickets WHERE event_id = $1 AND state = 'AVAILABLE' FOR UPDATE",
                rollback_event,
            )
            try:
                await purchase(pool, rollback_event, buyer_id, rollback_key)
            except RetryableAllocation:
                retry_exhausted = True
            finally:
                await transaction.rollback()
        recovered = await purchase(pool, rollback_event, buyer_id, rollback_key)
        checks["rolled-back ticket is available to a same-key retry"] = (
            retry_exhausted and recovered.status == "CONFIRMED"
        )

        # A sale-opening check must roll back the request key and leave stock.
        closed_event = await create_event(pool, tickets=1, opens_in_future=True)
        event_ids.append(closed_event)
        closed_key = f"closed-{uuid.uuid4().hex}"
        try:
            await purchase(pool, closed_event, "closed-buyer", closed_key)
        except ValueError:
            async with pool.acquire() as connection:
                request_exists = await connection.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM purchase_requests WHERE buyer_id = $1 AND idempotency_key = $2)",
                    "closed-buyer",
                    closed_key,
                )
                available = await connection.fetchval(
                    "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'AVAILABLE'",
                    closed_event,
                )
            checks["closed sale leaves no request key and keeps ticket"] = (
                not request_exists and available == 1
            )
        else:
            checks["closed sale leaves no request key and keeps ticket"] = False

        print(json.dumps({"checks": checks, "passed": sum(checks.values()), "total": len(checks)}, indent=2))
        if not all(checks.values()):
            raise SystemExit("one or more edge checks failed")
    finally:
        for event_id in event_ids:
            await cleanup_event(pool, event_id)
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
