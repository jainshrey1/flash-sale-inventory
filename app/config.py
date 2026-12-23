"""Environment-backed service settings."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL", "postgresql://flashsale:local-dev-password@127.0.0.1:5432/flashsale"
    )
    event_id: str = os.getenv("EVENT_ID", "concert-2026")
    db_pool_min_size: int = _int("DB_POOL_MIN_SIZE", 1)
    db_pool_max_size: int = _int("DB_POOL_MAX_SIZE", 10)
    db_acquire_timeout_seconds: float = _float("DB_ACQUIRE_TIMEOUT_SECONDS", 0.5)
    max_allocation_retries: int = _int("MAX_ALLOCATION_RETRIES", 3)
    outbox_poll_seconds: float = _float("OUTBOX_POLL_SECONDS", 0.25)
    outbox_lease_seconds: int = _int("OUTBOX_LEASE_SECONDS", 30)


settings = Settings()
