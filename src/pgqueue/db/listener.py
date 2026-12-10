"""PostgreSQL LISTEN / NOTIFY wakeup broadcaster for idle workers."""

from __future__ import annotations

import asyncio


class WakeupListener:
    """Maintains a dedicated LISTEN connection and wakes sleeping async workers."""

    def __init__(self, dsn: str, channel: str = "sms_wakeup") -> None:
        self._dsn = dsn
        self._channel = channel
        self._event = asyncio.Event()

    async def run(self, stop_event: asyncio.Event) -> None:
        """Listen for PostgreSQL NOTIFY signals with automatic reconnect."""
        raise NotImplementedError("TODO (Stage 1): Implement LISTEN loop with psycopg.")

    async def wait(self, timeout: float = 1.0) -> None:
        """Wait for a wakeup notification or fallback polling timeout."""
        raise NotImplementedError("TODO (Stage 1): Wait on internal asyncio.Event.")
