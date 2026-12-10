"""Background maintenance loops: lease reaper and scheduled-message promoter."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from datetime import timedelta

from pgqueue.db.repository import QueueBackend

logger = logging.getLogger(__name__)


async def run_reaper_loop(
    backend: QueueBackend,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 5.0,
    retry_backoff: timedelta = timedelta(seconds=5),
    on_reclaim: Callable[[int], None] | None = None,
) -> None:
    """Periodically reclaim expired channel leases from crashed or hung workers."""
    while not stop_event.is_set():
        try:
            reclaimed = await backend.reclaim_expired_leases(retry_backoff)
            if reclaimed > 0:
                logger.info("Reaper reclaimed %d expired lease(s)", reclaimed)
                if on_reclaim is not None:
                    on_reclaim(reclaimed)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("Reaper loop error: %s", exc)

        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)


async def run_promoter_loop(
    backend: QueueBackend,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 1.0,
    batch_size: int = 1000,
    on_promote: Callable[[int], None] | None = None,
) -> None:
    """Periodically promote due scheduled/retry SMS into the queued state."""
    while not stop_event.is_set():
        try:
            promoted = await backend.promote_scheduled(batch_size=batch_size)
            if promoted > 0 and on_promote is not None:
                on_promote(promoted)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("Promoter loop error: %s", exc)

        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
