"""PostgreSQL LISTEN / NOTIFY wakeup broadcaster for idle workers."""

from __future__ import annotations

import asyncio
import contextlib
import logging

import psycopg
from psycopg import sql

logger = logging.getLogger(__name__)


class WakeupListener:
    """Maintains a dedicated LISTEN connection and wakes sleeping async workers.

    Uses a generation-swapped asyncio.Event so multiple concurrent workers never
    miss a wakeup notification and never busy-spin.
    """

    def __init__(self, dsn: str, channel: str = "sms_wakeup") -> None:
        self._dsn = dsn
        self._channel = channel
        self._generation = 0
        self._event = asyncio.Event()

    @property
    def generation(self) -> int:
        return self._generation

    def trigger(self) -> None:
        """Broadcast wakeup to all currently waiting workers."""
        self._generation += 1
        old = self._event
        self._event = asyncio.Event()
        old.set()

    async def wait(self, last_generation: int, timeout: float = 1.0) -> int:
        """Wait until a new notification arrives or timeout elapses."""
        if self._generation != last_generation:
            return self._generation
        ev = self._event
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        return self._generation

    async def run(self, stop_event: asyncio.Event) -> None:
        """Listen for PostgreSQL NOTIFY signals with automatic reconnect."""
        while not stop_event.is_set():
            try:
                async with await psycopg.AsyncConnection.connect(
                    self._dsn,
                    autocommit=True,
                ) as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(
                            sql.SQL("LISTEN {}").format(sql.Identifier(self._channel))
                        )
                    self.trigger()
                    while not stop_event.is_set():
                        gen = conn.notifies(timeout=0.5)
                        async for _notify in gen:
                            self.trigger()
                            if stop_event.is_set():
                                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                if stop_event.is_set():
                    break
                logger.warning("WakeupListener error (%s); reconnecting in 1s...", exc)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=1.0)
