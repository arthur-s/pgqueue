"""Background maintenance loops: lease reaper and scheduled-message promoter."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from pgqueue.db.repository import QueueBackend


async def run_reaper_loop(
    backend: QueueBackend,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 5.0,
    retry_backoff: timedelta = timedelta(seconds=5),
) -> None:
    """Periodically reclaim expired channel leases from crashed or hung workers."""
    raise NotImplementedError("TODO (Stage 2): Implement lease reaper loop.")


async def run_promoter_loop(
    backend: QueueBackend,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 1.0,
    batch_size: int = 1000,
) -> None:
    """Periodically promote due scheduled/retry SMS into the queued state."""
    raise NotImplementedError("TODO (Stage 2): Implement scheduled promoter loop.")
