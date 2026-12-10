"""Backend-agnostic QueueBackend protocol and PostgreSQL repository implementation."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Protocol

from psycopg_pool import AsyncConnectionPool

from pgqueue.models import ClaimedSms, NewSmsMessage, QueueSnapshot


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
    ) -> bool:
        """Handle transient retry or permanent failure and release the channel."""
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
        """Collect current channel occupancy and queue depths."""
        ...


class PostgresQueueRepository:
    """PostgreSQL implementation of QueueBackend backed by PL/pgSQL and SKIP LOCKED."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    async def enqueue_batch(self, messages: Sequence[NewSmsMessage]) -> int:
        raise NotImplementedError("TODO (Stage 1): Bulk insert via COPY / executemany + NOTIFY.")

    async def claim_next(
        self,
        worker_id: str,
        lease_duration: timedelta,
        tx_reserved_channels: int,
    ) -> ClaimedSms | None:
        raise NotImplementedError("TODO (Stage 1): Call claim_next_sms(...) PL/pgSQL function.")

    async def ack(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        raise NotImplementedError("TODO (Stage 1): Call ack_sms(...) PL/pgSQL function.")

    async def nack(
        self,
        message_id: int,
        channel_id: int,
        worker_id: str,
        error: str,
        permanent: bool,
        backoff: timedelta,
    ) -> bool:
        raise NotImplementedError("TODO (Stage 1): Call nack_sms(...) PL/pgSQL function.")

    async def cancel_campaign(self, campaign_id: int) -> int:
        raise NotImplementedError("TODO (Stage 1): Cancel queued/scheduled campaign messages.")

    async def reclaim_expired_leases(self, backoff: timedelta) -> int:
        raise NotImplementedError("TODO (Stage 1): Call reclaim_expired_leases(...).")

    async def promote_scheduled(self, batch_size: int = 1000) -> int:
        raise NotImplementedError("TODO (Stage 1): Call promote_scheduled_sms(...).")

    async def get_snapshot(self) -> QueueSnapshot:
        raise NotImplementedError("TODO (Stage 1): Query sending_channels & sms_messages stats.")
