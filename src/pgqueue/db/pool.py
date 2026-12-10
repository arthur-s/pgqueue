"""Async PostgreSQL connection pool and SQL migration runner."""

from __future__ import annotations

from pathlib import Path

from psycopg_pool import AsyncConnectionPool


def create_pool(dsn: str, min_size: int = 4, max_size: int = 25) -> AsyncConnectionPool:
    """Create a configured psycopg AsyncConnectionPool (open via async context manager)."""
    raise NotImplementedError("TODO (Stage 1): Configure AsyncConnectionPool.")


async def apply_sql_migrations(pool: AsyncConnectionPool, sql_dir: Path) -> None:
    """Execute ordered SQL files (001_*.sql, 002_*.sql, ...) against PostgreSQL."""
    raise NotImplementedError("TODO (Stage 1): Execute SQL migration scripts.")
