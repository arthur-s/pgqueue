"""Async PostgreSQL connection pool and SQL migration runner."""

from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg_pool import AsyncConnectionPool

from pgqueue.config import Settings


def get_default_sql_dir() -> Path:
    """Locate the repository sql/ directory relative to the package or CWD."""
    cwd_sql = Path.cwd() / "sql"
    if cwd_sql.is_dir():
        return cwd_sql
    # Editable install under src/pgqueue/db/pool.py -> repo root is 3 levels up
    repo_sql = Path(__file__).resolve().parents[3] / "sql"
    if repo_sql.is_dir():
        return repo_sql
    raise FileNotFoundError("Could not locate 'sql/' migrations directory.")


def create_pool(
    dsn: str,
    *,
    min_size: int = 4,
    max_size: int = 25,
) -> AsyncConnectionPool:
    """Create a configured psycopg AsyncConnectionPool (must be opened via context manager)."""
    return AsyncConnectionPool(
        conninfo=dsn,
        min_size=min_size,
        max_size=max_size,
        open=False,
        kwargs={"autocommit": False},
    )


async def apply_sql_migrations(
    pool: AsyncConnectionPool,
    sql_dir: Path | None = None,
) -> list[str]:
    """Execute ordered SQL files (001_*.sql, 002_*.sql, ...) against PostgreSQL."""
    directory = sql_dir or get_default_sql_dir()
    sql_files = sorted(directory.glob("*.sql"))
    if not sql_files:
        raise FileNotFoundError(f"No .sql files found in {directory}")

    applied: list[str] = []
    async with pool.connection() as conn:
        for sql_file in sql_files:
            script = sql_file.read_text(encoding="utf-8")
            async with conn.cursor() as cur:
                await cur.execute(script)
            await conn.commit()
            applied.append(sql_file.name)
    return applied


async def reset_database(
    pool: AsyncConnectionPool,
    sql_dir: Path | None = None,
) -> list[str]:
    """Drop all pgqueue tables/functions cleanly and reapply migrations."""
    drop_sql = """
        DROP FUNCTION IF EXISTS promote_scheduled_sms(INT);
        DROP FUNCTION IF EXISTS reclaim_expired_leases(INTERVAL);
        DROP FUNCTION IF EXISTS nack_sms(BIGINT, INT, TEXT, TEXT, BOOLEAN, INTERVAL);
        DROP FUNCTION IF EXISTS ack_sms(BIGINT, INT, TEXT);
        DROP FUNCTION IF EXISTS claim_next_sms(TEXT, INTERVAL, INT);
        DROP FUNCTION IF EXISTS sync_channels(INT);
        DROP TABLE IF EXISTS sms_messages CASCADE;
        DROP TABLE IF EXISTS sending_channels CASCADE;
        DROP TABLE IF EXISTS accounts CASCADE;
    """
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(drop_sql)
        await conn.commit()
    return await apply_sql_migrations(pool, sql_dir)


async def sync_runtime_configuration(
    pool: AsyncConnectionPool,
    settings: Settings,
    *,
    truncate_messages: bool = False,
) -> None:
    """Sync sending_channels and benchmark account QoS policies to match Settings."""
    channels = settings.effective_channels
    vip1_g = settings.effective_vip1_guaranteed_channels
    vip2_g = settings.effective_vip2_guaranteed_channels
    std_max = settings.effective_standard_max_channels
    vip1_max = min(channels, max(vip1_g + 2, round(channels * 0.6)))
    vip2_max = min(channels, max(vip2_g + 2, round(channels * 0.5)))

    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            if truncate_messages:
                await cur.execute("TRUNCATE TABLE sms_messages RESTART IDENTITY")
                await cur.execute(
                    """
                    UPDATE sending_channels
                    SET message_id = NULL,
                        account_id = NULL,
                        lane = NULL,
                        worker_id = NULL,
                        lease_until = NULL,
                        last_vtime = 0.0
                    """
                )
                await cur.execute(
                    """
                    UPDATE accounts
                    SET vtime = 0.0,
                        last_dispatched_at = '1970-01-01T00:00:00Z'
                    """
                )

            await cur.execute("SELECT sync_channels(%s)", (channels,))

            # Update VIP-1 and VIP-2 quotas
            await cur.execute(
                """
                UPDATE accounts
                SET guaranteed_channels = %s,
                    max_channels = %s,
                    burst_allowed = %s
                WHERE id = 1
                """,
                (vip1_g, vip1_max, settings.burst_allowed),
            )
            await cur.execute(
                """
                UPDATE accounts
                SET guaranteed_channels = %s,
                    max_channels = %s,
                    burst_allowed = %s
                WHERE id = 2
                """,
                (vip2_g, vip2_max, settings.burst_allowed),
            )
            # Update standard accounts
            await cur.execute(
                """
                UPDATE accounts
                SET guaranteed_channels = 0,
                    max_channels = %s,
                    burst_allowed = %s
                WHERE tier = 'standard'
                """,
                (std_max, settings.burst_allowed),
            )
        await conn.commit()


async def get_postgres_version(dsn: str) -> str:
    """Query PostgreSQL server_version string."""
    async with await psycopg.AsyncConnection.connect(dsn) as conn, conn.cursor() as cur:
        await cur.execute("SHOW server_version")
        row = await cur.fetchone()
        return str(row[0]) if row else "unknown"
