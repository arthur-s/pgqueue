"""Pytest fixtures for PostgreSQL connection pool and isolated test setup."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from pgqueue.config import Settings
from pgqueue.db.pool import (
    apply_sql_migrations,
    create_pool,
    sync_runtime_configuration,
)
from pgqueue.db.repository import PostgresQueueRepository


@pytest.fixture
def test_settings() -> Settings:
    """Deterministic 10-channel settings for integration tests."""
    dsn = os.getenv(
        "PGQUEUE_DATABASE_URL",
        "postgresql://pgqueue:pgqueue@localhost:5433/pgqueue",
    )
    return Settings(
        database_url=dsn,
        channels=10,
        worker_concurrency=10,
        tx_reserved_channels=2,
        vip1_guaranteed_channels=3,
        vip2_guaranteed_channels=2,
        standard_max_channels=3,
        burst_allowed=True,
        gateway_mean_latency_ms=2000.0,
    )


@pytest_asyncio.fixture
async def db_pool(test_settings: Settings) -> AsyncIterator:
    """Open an AsyncConnectionPool, apply migrations, and reset queue state per test."""
    pool = create_pool(test_settings.database_url, min_size=2, max_size=25)
    async with pool:
        await apply_sql_migrations(pool)
        # Clear any dedicated channel flags left by previous tests
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("UPDATE sending_channels SET dedicated_account_id = NULL")
            await conn.commit()
        await sync_runtime_configuration(pool, test_settings, truncate_messages=True)
        yield pool


@pytest_asyncio.fixture
async def repo(db_pool) -> PostgresQueueRepository:
    """Provide a clean PostgresQueueRepository bound to db_pool."""
    return PostgresQueueRepository(db_pool)
