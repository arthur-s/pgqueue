"""Multi-tenant SMS traffic generator driving OTP streams, bulk waves, and chaos."""

from __future__ import annotations

import asyncio

from pgqueue.db.repository import QueueBackend
from pgqueue.loadgen.profiles import LoadProfile
from pgqueue.worker.gateway import MockSmsGateway


class LoadGenerator:
    """Executes a deterministic LoadProfile against any QueueBackend implementation."""

    def __init__(
        self,
        backend: QueueBackend,
        gateway: MockSmsGateway,
        profile: LoadProfile,
        *,
        seed: int = 42,
    ) -> None:
        self._backend = backend
        self._gateway = gateway
        self._profile = profile
        self._seed = seed

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run all load phases in order until duration elapses or stop_event is set."""
        raise NotImplementedError("TODO (Stage 4): Orchestrate OTP, bulk, VIP, and chaos phases.")
