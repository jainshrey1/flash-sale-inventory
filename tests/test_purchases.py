from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace

import asyncpg
import httpx
import pytest

from app.config import settings
from app.main import app
from app.purchases import KeyConflict, PurchaseService
from tests.conftest import add_tickets


@pytest.mark.asyncio
async def test_one_ticket_with_1000_competing_buyers(test_pool, event_id):
    await add_tickets(test_pool, event_id, 1)
    service = PurchaseService(test_pool, settings)

    results = await asyncio.gather(
        *(
            service.purchase(event_id, f"buyer-{index}", f"key-{uuid.uuid4().hex}")
            for index in range(1000)
        ),
        return_exceptions=True,
    )

    confirmed = [result for result in results if getattr(result, "status", None) == "CONFIRMED"]
    assert len(confirmed) == 1
    async with test_pool.acquire() as connection:
        sold = await connection.fetchval(
            "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'SOLD'",
            event_id,
        )
        orders = await connection.fetchval(
            "SELECT count(*) FROM orders WHERE event_id = $1", event_id
        )
    assert sold == orders == 1


@pytest.mark.asyncio
async def test_100_identical_requests_create_one_order(test_pool, event_id):
    await add_tickets(test_pool, event_id, 2)
    service = PurchaseService(test_pool, settings)
    key = f"same-{uuid.uuid4().hex}"

    results = await asyncio.gather(
        *(service.purchase(event_id, "same-buyer", key) for _ in range(100))
    )

    assert len({result.request_id for result in results}) == 1
    assert len({result.order_id for result in results}) == 1
    async with test_pool.acquire() as connection:
        count = await connection.fetchval(
            "SELECT count(*) FROM orders WHERE event_id = $1", event_id
        )
    assert count == 1


@pytest.mark.asyncio
async def test_same_buyer_key_cannot_change_event(test_pool, event_id):
    await add_tickets(test_pool, event_id, 1)
    other_event = f"test-{uuid.uuid4().hex}"
    async with test_pool.acquire() as connection:
        await connection.execute(
            "INSERT INTO events (id, opens_at) VALUES ($1, now() - interval '1 minute')",
            other_event,
        )
        await connection.execute(
            "INSERT INTO tickets (event_id, state) VALUES ($1, 'AVAILABLE')", other_event
        )
    try:
        service = PurchaseService(test_pool, settings)
        key = f"shared-{uuid.uuid4().hex}"
        await service.purchase(event_id, "same-buyer", key)
        with pytest.raises(KeyConflict):
            await service.purchase(other_event, "same-buyer", key)
    finally:
        async with test_pool.acquire() as connection:
            await connection.execute(
                "DELETE FROM outbox WHERE order_id IN (SELECT id FROM orders WHERE event_id = $1)",
                other_event,
            )
            await connection.execute("DELETE FROM orders WHERE event_id = $1", other_event)
            await connection.execute(
                "DELETE FROM purchase_requests WHERE event_id = $1", other_event
            )
            await connection.execute("DELETE FROM tickets WHERE event_id = $1", other_event)
            await connection.execute("DELETE FROM events WHERE id = $1", other_event)


@pytest.mark.asyncio
async def test_sold_out_result_is_idempotently_replayed(test_pool, event_id):
    service = PurchaseService(test_pool, settings)
    key = f"sold-{uuid.uuid4().hex}"

    first = await service.purchase(event_id, "buyer", key)
    assert first.status == "SOLD_OUT"

    await add_tickets(test_pool, event_id, 1)
    replay = await service.purchase(event_id, "buyer", key)
    assert replay.status == "SOLD_OUT"
    assert replay.request_id == first.request_id
    assert replay.replayed is True


@pytest.mark.asyncio
async def test_api_purchase_and_lost_response_retry(test_pool, event_id):
    await add_tickets(test_pool, event_id, 1)
    previous_pool = getattr(app.state, "pool", None)
    previous_service = getattr(app.state, "purchases", None)
    previous_settings = app.state.settings
    app.state.pool = test_pool
    app.state.settings = replace(settings, event_id=event_id)
    app.state.purchases = PurchaseService(test_pool, app.state.settings)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = {
                "X-Buyer-ID": "api-buyer",
                "Idempotency-Key": f"api-{uuid.uuid4().hex}",
            }
            first = await client.post(f"/events/{event_id}/purchases", headers=headers)
            replay = await client.post(f"/events/{event_id}/purchases", headers=headers)
            assert first.status_code == 201
            assert replay.status_code == 200
            assert first.json()["order_id"] == replay.json()["order_id"]

            order = await client.get(
                f"/orders/{first.json()['order_id']}",
                headers={"X-Buyer-ID": "api-buyer"},
            )
            request_result = await client.get(
                f"/purchase-requests/{headers['Idempotency-Key']}",
                headers={"X-Buyer-ID": "api-buyer"},
            )
            assert order.status_code == 200
            assert request_result.status_code == 200
            assert order.json()["ticket_id"] == first.json()["ticket_id"]
    finally:
        app.state.settings = previous_settings
        if previous_pool is None:
            del app.state.pool
        else:
            app.state.pool = previous_pool
        if previous_service is None:
            del app.state.purchases
        else:
            app.state.purchases = previous_service


@pytest.mark.asyncio
async def test_locked_ticket_is_retried_after_holder_rolls_back(test_pool, event_id):
    await add_tickets(test_pool, event_id, 1)
    async with test_pool.acquire() as holder:
        transaction = holder.transaction()
        await transaction.start()
        await holder.fetchval(
            "SELECT id FROM tickets WHERE event_id = $1 AND state = 'AVAILABLE' FOR UPDATE",
            event_id,
        )
        purchase_task = asyncio.create_task(
            PurchaseService(test_pool, settings).purchase(
                event_id, "retrying-buyer", f"retry-{uuid.uuid4().hex}"
            )
        )
        await asyncio.sleep(0.03)
        await transaction.rollback()
    result = await purchase_task
    assert result.status == "CONFIRMED"
    assert result.ticket_id is not None
