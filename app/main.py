"""FastAPI purchase endpoints for the concert ticket sale."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path as FilePath
from typing import Annotated

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Path, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse

from app.config import settings
from app.purchases import (
    EventNotFound,
    KeyConflict,
    PurchaseResult,
    PurchaseService,
    RetryableAllocation,
    SaleNotOpen,
    StillPending,
)


@asynccontextmanager
async def lifespan(application: FastAPI):
    pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=2,
    )
    application.state.pool = pool
    application.state.settings = settings
    application.state.purchases = PurchaseService(pool, settings)
    try:
        yield
    finally:
        await pool.close()


app = FastAPI(title="Concert ticket flash sale", version="1.0.0", lifespan=lifespan)
app.state.settings = settings


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={"error": "invalid_request", "details": [e["msg"] for e in exc.errors()]},
    )


def check_event(event_id: str, event_config) -> None:
    if event_id != event_config.event_id:
        raise HTTPException(status_code=404, detail={"error": "event_not_found"})


def result_body(result: PurchaseResult) -> dict[str, object]:
    body = asdict(result)
    body.pop("replayed", None)
    return body


@app.get("/health")
async def health(request: Request) -> dict[str, str]:
    """Readiness endpoint: succeeds only while PostgreSQL responds."""
    try:
        config = request.app.state.settings
        async with request.app.state.pool.acquire(
            timeout=config.db_acquire_timeout_seconds
        ) as connection:
            await connection.execute("SELECT 1")
    except (asyncpg.PostgresError, TimeoutError):
        raise HTTPException(status_code=503, detail={"error": "database_unavailable"})
    return {"status": "ok"}


@app.get("/", include_in_schema=False, response_class=HTMLResponse)
async def purchase_page() -> HTMLResponse:
    page = FilePath(__file__).parent / "static" / "index.html"
    return HTMLResponse(content=page.read_text(encoding="utf-8"))


@app.get("/events/{event_id}/availability")
async def availability(
    request: Request,
    event_id: Annotated[str, Path(min_length=1, max_length=64)],
) -> dict[str, int | str]:
    config = request.app.state.settings
    check_event(event_id, config)
    try:
        async with request.app.state.pool.acquire(
            timeout=config.db_acquire_timeout_seconds
        ) as connection:
            remaining = await connection.fetchval(
                "SELECT count(*) FROM tickets WHERE event_id = $1 AND state = 'AVAILABLE'",
                event_id,
            )
    except (asyncpg.PostgresError, TimeoutError):
        raise HTTPException(status_code=503, detail={"error": "database_unavailable"})
    return {"event_id": event_id, "available": remaining}


@app.post("/events/{event_id}/purchases", response_model=None)
async def purchase(
    request: Request,
    event_id: Annotated[str, Path(min_length=1, max_length=64)],
    buyer_id: Annotated[str, Header(alias="X-Buyer-ID", min_length=1, max_length=128)],
    idempotency_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=8, max_length=128)
    ],
) -> JSONResponse:
    config = request.app.state.settings
    check_event(event_id, config)
    buyer_id = buyer_id.strip()
    if not buyer_id:
        raise HTTPException(status_code=400, detail={"error": "invalid_buyer_id"})
    try:
        result = await request.app.state.purchases.purchase(
            event_id, buyer_id, idempotency_key
        )
    except EventNotFound:
        raise HTTPException(status_code=404, detail={"error": "event_not_found"})
    except SaleNotOpen:
        raise HTTPException(status_code=409, detail={"error": "sale_not_open"})
    except KeyConflict:
        raise HTTPException(status_code=409, detail={"error": "key_conflict"})
    except (RetryableAllocation, StillPending, asyncpg.PostgresError, TimeoutError):
        raise HTTPException(
            status_code=503,
            detail={"error": "temporarily_unavailable", "retry_same_key": True},
            headers={"Retry-After": "1"},
        )

    if result.status == "SOLD_OUT":
        return JSONResponse(status_code=409, content={"error": "sold_out", **result_body(result)})
    return JSONResponse(
        status_code=200 if result.replayed else 201,
        content=result_body(result),
    )


@app.get("/orders/{order_id}")
async def get_order(
    request: Request,
    order_id: str,
    buyer_id: Annotated[str, Header(alias="X-Buyer-ID", min_length=1, max_length=128)],
) -> dict[str, object]:
    try:
        parsed_id = uuid.UUID(order_id)
    except ValueError:
        raise HTTPException(status_code=400, detail={"error": "invalid_order_id"})
    try:
        result = await request.app.state.purchases.get_order(
            parsed_id, buyer_id.strip()
        )
    except (asyncpg.PostgresError, TimeoutError):
        raise HTTPException(status_code=503, detail={"error": "database_unavailable"})
    if result is None:
        raise HTTPException(status_code=404, detail={"error": "order_not_found"})
    return result


@app.get("/purchase-requests/{idempotency_key}", response_model=None)
async def get_purchase_request(
    request: Request,
    idempotency_key: Annotated[str, Path(min_length=8, max_length=128)],
    buyer_id: Annotated[str, Header(alias="X-Buyer-ID", min_length=1, max_length=128)],
) -> JSONResponse:
    try:
        result = await request.app.state.purchases.get_request(
            buyer_id.strip(), idempotency_key
        )
    except (asyncpg.PostgresError, TimeoutError):
        raise HTTPException(status_code=503, detail={"error": "database_unavailable"})
    if result is None:
        raise HTTPException(status_code=404, detail={"error": "purchase_not_found"})
    if result.status == "SOLD_OUT":
        return JSONResponse(status_code=409, content={"error": "sold_out", **result_body(result)})
    return JSONResponse(status_code=200, content=result_body(result))


@app.middleware("http")
async def bound_request_wait(request: Request, call_next):
    """Bound API-side waiting so a burst fails quickly when the pool is busy."""
    gate = getattr(request.app.state, "request_gate", None)
    if gate is None:
        request.app.state.request_gate = asyncio.Semaphore(40)
        gate = request.app.state.request_gate
    try:
        await asyncio.wait_for(gate.acquire(), timeout=0.1)
    except TimeoutError:
        return JSONResponse(
            status_code=503,
            content={"error": "request_capacity_exhausted", "retry_same_key": True},
            headers={"Retry-After": "1"},
        )
    try:
        return await call_next(request)
    finally:
        gate.release()
