"""Backend-agnostic QueueBackend protocol and PostgreSQL repository implementation."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Protocol

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from pgqueue.models import (
    AccountConfig,
    AccountSnapshot,
    AccountTier,
    ChannelState,
    ClaimedSms,
    Lane,
    MessageStatus,
    NewSmsMessage,
    PostgresHealthStats,
    QueueSnapshot,
)


class QueueBackend(Protocol):
    """Common queue interface designed to stay identical across pgqueue and rabbitqueue."""

    async def enqueue_batch(self, messages: Sequence[NewSmsMessage]) -> int:
        """Persist a batch of SMS messages and notify waiting workers."""
        ...

    async def claim_next(
        self,
        worker_id: str,
        lease_duration: timedelta,
        tx_reserved_channels: int,
    ) -> ClaimedSms | None:
        """Atomically claim one eligible SMS according to fairness & VIP rules."""
        ...

    async def ack(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        """Mark SMS as sent and release the sending channel."""
        ...

    async def nack(
        self,
        message_id: int,
        channel_id: int,
        worker_id: str,
        error: str,
        permanent: bool,
        backoff: timedelta,
    ) -> str:
        """Handle transient retry or permanent failure and return resulting status."""
        ...

    async def cancel_campaign(self, campaign_id: int) -> int:
        """Cancel all queued/scheduled SMS belonging to a campaign."""
        ...

    async def reclaim_expired_leases(self, backoff: timedelta) -> int:
        """Reclaim stuck channels whose lease_until has expired."""
        ...

    async def promote_scheduled(self, batch_size: int = 1000) -> int:
        """Move due scheduled/retry SMS into the queued state."""
        ...

    async def get_snapshot(self) -> QueueSnapshot:
        """Collect current channel occupancy, queue depths, and per-account stats."""
        ...

    async def get_status_counts(self) -> dict[str, int]:
        """Return total message counts grouped by MessageStatus."""
        ...

    async def get_accounts(self) -> dict[int, AccountConfig]:
        """Return all configured accounts keyed by account_id."""
        ...


class PostgresQueueRepository:
    """PostgreSQL implementation of QueueBackend backed by PL/pgSQL and SKIP LOCKED."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    async def enqueue_batch(self, messages: Sequence[NewSmsMessage]) -> int:
        if not messages:
            return 0

        now = datetime.now(UTC)
        has_immediately_queued = False
        rows: list[tuple[int, int | None, int, str, str, str, int, datetime]] = []

        for msg in messages:
            if msg.available_at is not None and msg.available_at > now:
                status = MessageStatus.SCHEDULED.value
                avail = msg.available_at
            else:
                status = MessageStatus.QUEUED.value
                avail = msg.available_at or now
                has_immediately_queued = True

            rows.append(
                (
                    msg.account_id,
                    msg.campaign_id,
                    int(msg.lane),
                    status,
                    msg.phone,
                    msg.body,
                    msg.max_attempts,
                    avail,
                )
            )

        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                if len(rows) >= 50:
                    async with cur.copy(
                        "COPY sms_messages "
                        "(account_id, campaign_id, lane, status, phone, body, "
                        "max_attempts, available_at) FROM STDIN"
                    ) as copy:
                        for row in rows:
                            await copy.write_row(row)
                else:
                    await cur.executemany(
                        """
                        INSERT INTO sms_messages (
                            account_id, campaign_id, lane, status,
                            phone, body, max_attempts, available_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        rows,
                    )

                if has_immediately_queued:
                    await cur.execute("SELECT pg_notify('sms_wakeup', 'enqueue')")
            await conn.commit()

        return len(rows)

    async def claim_next(
        self,
        worker_id: str,
        lease_duration: timedelta,
        tx_reserved_channels: int,
    ) -> ClaimedSms | None:
        async with self._pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    "SELECT * FROM claim_next_sms(%s, %s, %s)",
                    (worker_id, lease_duration, tx_reserved_channels),
                )
                row = await cur.fetchone()
            await conn.commit()

        if row is None:
            return None

        return ClaimedSms(
            channel_id=row["channel_id"],
            message_id=row["message_id"],
            account_id=row["account_id"],
            lane=Lane(row["lane"]),
            phone=row["phone"],
            body=row["body"],
            attempts=row["attempts"],
            enqueued_at=row["enqueued_at"],
            claimed_at=row["claimed_at"],
        )

    async def ack(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT ack_sms(%s, %s, %s)",
                    (message_id, channel_id, worker_id),
                )
                row = await cur.fetchone()
            await conn.commit()
        return bool(row and row[0])

    async def nack(
        self,
        message_id: int,
        channel_id: int,
        worker_id: str,
        error: str,
        permanent: bool,
        backoff: timedelta,
    ) -> str:
        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT nack_sms(%s, %s, %s, %s, %s, %s)",
                    (message_id, channel_id, worker_id, error, permanent, backoff),
                )
                row = await cur.fetchone()
            await conn.commit()
        return str(row[0]) if row else "stale"

    async def cancel_campaign(self, campaign_id: int) -> int:
        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE sms_messages
                    SET status = 'canceled',
                        updated_at = clock_timestamp()
                    WHERE campaign_id = %s
                      AND status IN ('queued', 'scheduled')
                    """,
                    (campaign_id,),
                )
                canceled = cur.rowcount
            await conn.commit()
        return max(0, canceled)

    async def reclaim_expired_leases(self, backoff: timedelta) -> int:
        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT reclaim_expired_leases(%s)", (backoff,))
                row = await cur.fetchone()
            await conn.commit()
        return int(row[0]) if row else 0

    async def promote_scheduled(self, batch_size: int = 1000) -> int:
        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT promote_scheduled_sms(%s)", (batch_size,))
                row = await cur.fetchone()
            await conn.commit()
        return int(row[0]) if row else 0

    async def get_accounts(self) -> dict[int, AccountConfig]:
        async with self._pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT id, name, tier, guaranteed_channels,
                           max_channels, burst_allowed, weight
                    FROM accounts
                    ORDER BY id
                    """
                )
                rows = await cur.fetchall()
            await conn.commit()

        return {
            int(r["id"]): AccountConfig(
                id=int(r["id"]),
                name=str(r["name"]),
                tier=AccountTier(r["tier"]),
                guaranteed_channels=int(r["guaranteed_channels"]),
                max_channels=int(r["max_channels"]),
                burst_allowed=bool(r["burst_allowed"]),
                weight=float(r["weight"]),
            )
            for r in rows
        }

    async def get_status_counts(self) -> dict[str, int]:
        async with self._pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT status, COUNT(*)::BIGINT FROM sms_messages GROUP BY status"
                )
                rows = await cur.fetchall()
            await conn.commit()
        return {str(status): int(count) for status, count in rows}

    async def get_snapshot(self) -> QueueSnapshot:
        async with self._pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                # 1. Channels with active account metadata
                await cur.execute(
                    """
                    SELECT
                        sc.channel_id,
                        sc.dedicated_account_id,
                        sc.message_id,
                        sc.account_id,
                        a.name AS account_name,
                        a.tier AS account_tier,
                        sc.lane,
                        sc.worker_id,
                        sc.lease_until
                    FROM sending_channels sc
                    LEFT JOIN accounts a ON a.id = sc.account_id
                    ORDER BY sc.channel_id
                    """
                )
                ch_rows = await cur.fetchall()

                # 2. Queued counts by (account_id, lane) using hot partial index
                await cur.execute(
                    """
                    SELECT account_id, lane, COUNT(*)::INT AS cnt
                    FROM sms_messages
                    WHERE status = 'queued'
                    GROUP BY account_id, lane
                    """
                )
                queued_rows = await cur.fetchall()

                # 3. Processing & scheduled global counts
                await cur.execute(
                    """
                    SELECT
                        (SELECT COUNT(*)::INT FROM sms_messages WHERE status = 'processing')
                            AS processing_count,
                        (SELECT COUNT(*)::INT FROM sms_messages WHERE status = 'scheduled')
                            AS scheduled_count
                    """
                )
                state_row = await cur.fetchone()

                # 4. Accounts + sent counts
                await cur.execute(
                    """
                    SELECT
                        a.id,
                        a.name,
                        a.tier,
                        a.guaranteed_channels,
                        COALESCE(s.sent_cnt, 0)::INT AS sent_total
                    FROM accounts a
                    LEFT JOIN (
                        SELECT account_id, COUNT(*)::INT AS sent_cnt
                        FROM sms_messages
                        WHERE status = 'sent'
                        GROUP BY account_id
                    ) s ON s.account_id = a.id
                    ORDER BY a.id
                    """
                )
                acct_rows = await cur.fetchall()
            await conn.commit()

        channels: list[ChannelState] = []
        in_flight_by_acct: dict[int, int] = {}
        active_channels = 0
        tx_channels_used = 0
        vip_channels_used = 0
        standard_channels_used = 0

        for r in ch_rows:
            lane_val = Lane(r["lane"]) if r["lane"] is not None else None
            channels.append(
                ChannelState(
                    channel_id=int(r["channel_id"]),
                    dedicated_account_id=r["dedicated_account_id"],
                    message_id=r["message_id"],
                    account_id=r["account_id"],
                    account_name=r["account_name"],
                    account_tier=r["account_tier"],
                    lane=lane_val,
                    worker_id=r["worker_id"],
                    lease_until=r["lease_until"],
                )
            )
            if r["message_id"] is not None:
                active_channels += 1
                acct_id = int(r["account_id"])
                in_flight_by_acct[acct_id] = in_flight_by_acct.get(acct_id, 0) + 1
                if lane_val == Lane.TRANSACTIONAL:
                    tx_channels_used += 1
                if r["account_tier"] == AccountTier.VIP.value:
                    vip_channels_used += 1
                else:
                    standard_channels_used += 1

        queued_tx_by_acct: dict[int, int] = {}
        queued_bulk_by_acct: dict[int, int] = {}
        tx_queue_depth = 0
        bulk_queue_depth = 0
        for r in queued_rows:
            acct_id = int(r["account_id"])
            cnt = int(r["cnt"])
            if int(r["lane"]) == int(Lane.TRANSACTIONAL):
                queued_tx_by_acct[acct_id] = cnt
                tx_queue_depth += cnt
            else:
                queued_bulk_by_acct[acct_id] = cnt
                bulk_queue_depth += cnt

        accounts = [
            AccountSnapshot(
                account_id=int(r["id"]),
                name=str(r["name"]),
                tier=str(r["tier"]),
                guaranteed_channels=int(r["guaranteed_channels"]),
                in_flight=in_flight_by_acct.get(int(r["id"]), 0),
                queued_tx=queued_tx_by_acct.get(int(r["id"]), 0),
                queued_bulk=queued_bulk_by_acct.get(int(r["id"]), 0),
                sent_total=int(r["sent_total"]),
            )
            for r in acct_rows
        ]

        return QueueSnapshot(
            active_channels=active_channels,
            total_channels=len(channels),
            tx_channels_used=tx_channels_used,
            vip_channels_used=vip_channels_used,
            standard_channels_used=standard_channels_used,
            tx_queue_depth=tx_queue_depth,
            bulk_queue_depth=bulk_queue_depth,
            processing_count=int(state_row["processing_count"]) if state_row else 0,
            scheduled_count=int(state_row["scheduled_count"]) if state_row else 0,
            channels=channels,
            accounts=accounts,
        )

    async def get_health_stats(self) -> PostgresHealthStats:
        """Query PostgreSQL internal bloat, index size, and connection metrics."""
        async with self._pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    SELECT
                        COALESCE(n_live_tup, 0)::BIGINT AS live_tuples,
                        COALESCE(n_dead_tup, 0)::BIGINT AS dead_tuples,
                        COALESCE(autovacuum_count, 0)::BIGINT AS autovacuum_count,
                        pg_table_size('sms_messages')::DOUBLE PRECISION
                            / (1024.0 * 1024.0) AS table_size_mb,
                        pg_indexes_size('sms_messages')::DOUBLE PRECISION
                            / (1024.0 * 1024.0) AS index_size_mb,
                        (
                            SELECT COUNT(*)::INT
                            FROM pg_stat_activity
                            WHERE datname = current_database()
                        ) AS active_connections
                    FROM pg_stat_user_tables
                    WHERE relname = 'sms_messages'
                    """
                )
                row = await cur.fetchone()
            await conn.commit()

        if row is None:
            return PostgresHealthStats()

        return PostgresHealthStats(
            live_tuples=int(row["live_tuples"]),
            dead_tuples=int(row["dead_tuples"]),
            table_size_mb=round(float(row["table_size_mb"]), 3),
            index_size_mb=round(float(row["index_size_mb"]), 3),
            active_connections=int(row["active_connections"]),
            autovacuum_count=int(row["autovacuum_count"]),
        )
