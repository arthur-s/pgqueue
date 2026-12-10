"""Async worker pool executing Claim -> Send -> Ack/Nack lifecycle."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from pgqueue.db.listener import WakeupListener
from pgqueue.db.repository import QueueBackend
from pgqueue.worker.gateway import MockSmsGateway


class WorkerPool:
    """Manages N concurrent async workers sharing the global channel pool."""

    def __init__(
        self,
        backend: QueueBackend,
        gateway: MockSmsGateway,
        listener: WakeupListener | None = None,
        *,
        worker_prefix: str = "worker",
        concurrency: int = 10,
        lease_duration: timedelta = timedelta(seconds=30),
        tx_reserved_channels: int = 2,
    ) -> None:
        self._backend = backend
        self._gateway = gateway
        self._listener = listener
        self._worker_prefix = worker_prefix
        self._concurrency = concurrency
        self._lease_duration = lease_duration
        self._tx_reserved_channels = tx_reserved_channels

    async def run(self, stop_event: asyncio.Event) -> None:
        """Launch worker tasks and wait for graceful shutdown on stop_event."""
        raise NotImplementedError("TODO (Stage 2): Spawn async worker loops.")
