from __future__ import annotations

import os
import uuid

import asyncpg
import pytest_asyncio

from app.config import settings


@pytest_asyncio.fixture
async def test_pool() -> asyncpg.Pool:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "Set TEST_DATABASE_URL to a disposable PostgreSQL database before running tests"
        )
    pool = await asyncpg.create_pool(dsn=dsn, min_size=1, max_size=20)
    yield pool
    await pool.close()


@pytest_asyncio.fixture
async def event_id(test_pool: asyncpg.Pool) -> str:
    event_id = f"test-{uuid.uuid4().hex}"
    async with test_pool.acquire() as connection:
        await connection.execute(
            "INSERT INTO events (id, opens_at) VALUES ($1, now() - interval '1 minute')",
            event_id,
        )
    yield event_id
    async with test_pool.acquire() as connection:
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


async def add_tickets(pool: asyncpg.Pool, event_id: str, count: int) -> None:
    async with pool.acquire() as connection:
        await connection.executemany(
            "INSERT INTO tickets (event_id, state) VALUES ($1, 'AVAILABLE')",
            [(event_id,) for _ in range(count)],
        )
