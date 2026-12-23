"""Race 1,000 buyers for one temporary ticket and verify exactly one winner."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
import uuid
from collections import Counter

import asyncpg

from scripts.purchase import PurchaseResult, purchase


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--buyers", type=int, default=1000)
    args = parser.parse_args()
    if args.buyers < 2:
        raise SystemExit("--buyers must be at least 2")

    dsn = os.getenv(
        "DATABASE_URL",
        "postgresql://flashsale:local-dev-password@127.0.0.1:5432/flashsale",
    )
    event_id = f"race-{uuid.uuid4().hex[:16]}"
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=min(args.buyers, 50))
    started = time.perf_counter()
    try:
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    "INSERT INTO events (id, opens_at) VALUES ($1, now() - interval '1 minute')",
                    event_id,
                )
                await connection.execute(
                    "INSERT INTO tickets (event_id, state) VALUES ($1, 'AVAILABLE')",
                    event_id,
                )

        outcomes = await asyncio.gather(
            *(
                purchase(
                    pool,
                    event_id,
                    f"race-buyer-{index}",
                    f"{event_id}-{index}",
                )
                for index in range(args.buyers)
            ),
            return_exceptions=True,
        )
        counts = Counter(
            outcome.status
            for outcome in outcomes
            if isinstance(outcome, PurchaseResult)
        )
        errors = [repr(outcome) for outcome in outcomes if isinstance(outcome, Exception)]
        async with pool.acquire() as connection:
            sold = await connection.fetchval(
                "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'SOLD'",
                event_id,
            )
            orders = await connection.fetchval(
                "SELECT count(*) FROM orders WHERE event_id = $1", event_id
            )
        elapsed = time.perf_counter() - started
        completed = counts["CONFIRMED"] + counts["SOLD_OUT"]
        report = {
            "buyers": args.buyers,
            "completed": completed,
            "confirmed": counts["CONFIRMED"],
            "sold_out": counts["SOLD_OUT"],
            "errors": len(errors),
            "tickets_sold": sold,
            "orders": orders,
            "elapsed_seconds": round(elapsed, 3),
            "no_oversell": sold == orders == 1,
            "all_buyers_completed": completed == args.buyers and not errors,
        }
        print(json.dumps(report, indent=2))
        if errors:
            print("sample errors:", errors[:5])
        if not report["no_oversell"] or not report["all_buyers_completed"]:
            raise SystemExit("race verification failed")
    finally:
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
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
