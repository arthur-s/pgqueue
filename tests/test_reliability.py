"""Integration tests for lease expiry recovery, retries, cancellation, and concurrency."""

import pytest


@pytest.mark.skip(reason="Pending Stage 1-3 implementation")
async def test_reaper_reclaims_expired_lease() -> None:
    """A hung worker's channel must be freed and the SMS retried after lease_until expires."""


@pytest.mark.skip(reason="Pending Stage 1-3 implementation")
async def test_zombie_worker_cannot_overwrite_reclaimed_message() -> None:
    """Late ack from an expired worker must not corrupt status owned by a new worker."""


@pytest.mark.skip(reason="Pending Stage 1-3 implementation")
async def test_cancel_campaign_stops_queued_messages() -> None:
    """Canceling a campaign must transition queued/scheduled SMS to canceled."""


@pytest.mark.skip(reason="Pending Stage 1-3 implementation")
async def test_no_deadlocks_under_high_worker_contention() -> None:
    """20 concurrent workers claiming simultaneously must complete without deadlocks."""
