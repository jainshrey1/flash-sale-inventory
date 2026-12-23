"""Run 10,000 distinct database purchases and report the three-second target."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import time
import uuid

import asyncpg

from scripts.purchase import PurchaseResult, purchase


async def timed_purchase(pool, event_id: str, buyer_number: int):
    buyer_id = f"load-buyer-{uuid.uuid4().hex}"
    key = f"load-{event_id}-{buyer_number}-{uuid.uuid4().hex}"
    start = time.perf_counter()
    result = await purchase(pool, event_id, buyer_id, key)
    return result, time.perf_counter() - start


async def main() -> None:
    parser = argparse.ArgumentParser(
        description="Measure a fresh event's distinct purchase throughput"
    )
    parser.add_argument("--event-id", default="concert-2026")
    parser.add_argument("--buyers", type=int, default=10000)
    parser.add_argument("--connections", type=int, default=40)
    args = parser.parse_args()
    if args.buyers < 1 or args.connections < 1:
        raise SystemExit("buyers and connections must be positive")

    dsn = os.getenv(
        "DATABASE_URL",
        "postgresql://flashsale:local-dev-password@127.0.0.1:5432/flashsale",
    )
    pool = await asyncpg.create_pool(
        dsn, min_size=args.connections, max_size=args.connections, command_timeout=5
    )
    try:
        async with pool.acquire() as connection:
            available = await connection.fetchval(
                "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'AVAILABLE'",
                args.event_id,
            )
        if available != args.buyers:
            raise SystemExit(
                f"expected exactly {args.buyers} fresh tickets for {args.event_id}, found {available}; reseed first"
            )

        started = time.perf_counter()
        results = await asyncio.gather(
            *(timed_purchase(pool, args.event_id, index) for index in range(args.buyers)),
            return_exceptions=True,
        )
        elapsed = time.perf_counter() - started
        purchases = [
            value for value in results if isinstance(value, tuple) and isinstance(value[0], PurchaseResult)
        ]
        confirmed = [value[0] for value in purchases if value[0].status == "CONFIRMED"]
        distinct_confirmed = len({result.order_id for result in confirmed})
        latencies_ms = sorted(value[1] * 1000 for value in purchases)
        failures = sum(isinstance(value, Exception) for value in results)
        async with pool.acquire() as connection:
            sold = await connection.fetchval(
                "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'SOLD'",
                args.event_id,
            )
            orders = await connection.fetchval(
                "SELECT count(*) FROM orders WHERE event_id = $1", args.event_id
            )
        p50 = statistics.median(latencies_ms) if latencies_ms else 0
        p95 = latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))] if latencies_ms else 0
        report = {
            "buyers": args.buyers,
            "confirmed": distinct_confirmed,
            "failures": failures,
            "tickets_sold": sold,
            "orders": orders,
            "elapsed_seconds": round(elapsed, 3),
            "p50_ms": round(p50, 1),
            "p95_ms": round(p95, 1),
            "confirmed_per_second": round(len(confirmed) / elapsed, 1) if elapsed else 0,
            "three_second_target_met": (
                distinct_confirmed == args.buyers
                and sold == orders == args.buyers
                and elapsed <= 3
            ),
        }
        print(json.dumps(report, indent=2))
        if not report["three_second_target_met"]:
            raise SystemExit("10,000-ticket three-second acceptance target was not met")
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
