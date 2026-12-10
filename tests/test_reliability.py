"""Integration tests for lease expiry recovery, retries, cancellation, and concurrency."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from pgqueue.db.repository import PostgresQueueRepository
from pgqueue.models import Lane, NewSmsMessage

LEASE = timedelta(seconds=30)


def _msgs(
    account_id: int, count: int, *, campaign_id: int | None = None, max_attempts: int = 3
) -> list[NewSmsMessage]:
    return [
        NewSmsMessage(
            account_id=account_id,
            campaign_id=campaign_id,
            phone=f"+7922000{i:04d}",
            body=f"msg #{i}",
            lane=Lane.BULK,
            max_attempts=max_attempts,
        )
        for i in range(count)
    ]


async def test_reaper_reclaims_expired_lease(db_pool, repo: PostgresQueueRepository) -> None:
    """A hung worker's channel must be freed and the SMS retried after lease_until expires."""
    await repo.enqueue_batch(_msgs(account_id=3, count=1))
    claimed = await repo.claim_next("worker-hung", LEASE, tx_reserved_channels=2)
    assert claimed is not None

    # Simulate lease expiration without sleeping 30 seconds
    async with db_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE sending_channels
                SET lease_until = clock_timestamp() - INTERVAL '5 seconds'
                WHERE channel_id = %s
                """,
                (claimed.channel_id,),
            )
            await cur.execute(
                """
                UPDATE sms_messages
                SET lease_until = clock_timestamp() - INTERVAL '5 seconds'
                WHERE id = %s
                """,
                (claimed.message_id,),
            )
        await conn.commit()

    reclaimed = await repo.reclaim_expired_leases(backoff=timedelta(seconds=0))
    assert reclaimed == 1

    promoted = await repo.promote_scheduled()
    assert promoted == 1

    reclaimed_sms = await repo.claim_next("worker-healthy", LEASE, tx_reserved_channels=2)
    assert reclaimed_sms is not None
    assert reclaimed_sms.message_id == claimed.message_id
    assert reclaimed_sms.attempts == 2


async def test_zombie_worker_cannot_overwrite_reclaimed_message(
    db_pool,
    repo: PostgresQueueRepository,
) -> None:
    """Late ack/nack from an expired worker must not corrupt status owned by a new worker."""
    await repo.enqueue_batch(_msgs(account_id=3, count=1))
    first = await repo.claim_next("worker-zombie", LEASE, tx_reserved_channels=2)
    assert first is not None

    # Expire lease, reclaim, promote, and let a fresh worker claim the same SMS
    async with db_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE sending_channels SET lease_until = clock_timestamp() - INTERVAL '1 second'"
            )
            await cur.execute(
                "UPDATE sms_messages SET lease_until = clock_timestamp() - INTERVAL '1 second'"
            )
        await conn.commit()

    assert await repo.reclaim_expired_leases(backoff=timedelta(seconds=0)) == 1
    assert await repo.promote_scheduled() == 1
    second = await repo.claim_next("worker-fresh", LEASE, tx_reserved_channels=2)
    assert second is not None
    assert second.message_id == first.message_id

    # Zombie worker tries late ack & late nack -> both rejected!
    assert await repo.ack(first.message_id, first.channel_id, "worker-zombie") is False
    stale = await repo.nack(
        first.message_id,
        first.channel_id,
        "worker-zombie",
        error="late error",
        permanent=True,
        backoff=timedelta(0),
    )
    assert stale == "stale"

    # Fresh worker can still ack cleanly
    assert await repo.ack(second.message_id, second.channel_id, "worker-fresh") is True
    counts = await repo.get_status_counts()
    assert counts.get("sent") == 1


async def test_nack_retries_until_dead_and_permanent_fails(repo: PostgresQueueRepository) -> None:
    """Transient errors retry up to max_attempts -> dead; permanent errors -> failed."""
    await repo.enqueue_batch(_msgs(account_id=3, count=1, max_attempts=2))

    # Attempt 1 -> transient -> scheduled
    c1 = await repo.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c1 is not None and c1.attempts == 1
    st1 = await repo.nack(c1.message_id, c1.channel_id, "w-1", "503", False, timedelta(seconds=0))
    assert st1 == "scheduled"

    assert await repo.promote_scheduled() == 1

    # Attempt 2 (== max_attempts) -> transient -> dead (DLQ)
    c2 = await repo.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c2 is not None and c2.attempts == 2
    st2 = await repo.nack(c2.message_id, c2.channel_id, "w-1", "503", False, timedelta(seconds=0))
    assert st2 == "dead"

    # Permanent error -> failed immediately on attempt 1
    await repo.enqueue_batch(_msgs(account_id=3, count=1, max_attempts=3))
    c3 = await repo.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c3 is not None
    st3 = await repo.nack(c3.message_id, c3.channel_id, "w-1", "400 bad phone", True, timedelta(0))
    assert st3 == "failed"


async def test_cancel_campaign_stops_queued_messages(repo: PostgresQueueRepository) -> None:
    """Canceling a campaign marks queued/scheduled SMS canceled without touching in-flight."""
    await repo.enqueue_batch(_msgs(account_id=3, count=20, campaign_id=777))

    in_flight_1 = await repo.claim_next("w-1", LEASE, tx_reserved_channels=2)
    in_flight_2 = await repo.claim_next("w-2", LEASE, tx_reserved_channels=2)
    assert in_flight_1 is not None and in_flight_2 is not None

    canceled = await repo.cancel_campaign(777)
    assert canceled == 18

    assert await repo.ack(in_flight_1.message_id, in_flight_1.channel_id, "w-1") is True
    assert await repo.ack(in_flight_2.message_id, in_flight_2.channel_id, "w-2") is True

    counts = await repo.get_status_counts()
    assert counts == {"sent": 2, "canceled": 18}


async def test_no_deadlocks_under_high_worker_contention(repo: PostgresQueueRepository) -> None:
    """20 concurrent workers claiming + inserts must never deadlock or exceed 10 channels."""
    for acct_id in (1, 2, 3, 4, 5, 8, 9):
        await repo.enqueue_batch(_msgs(account_id=acct_id, count=10))

    async def claim_task(idx: int):
        return await repo.claim_next(f"race-w-{idx}", LEASE, tx_reserved_channels=2)

    async def insert_task(idx: int):
        return await repo.enqueue_batch(_msgs(account_id=3 + (idx % 3), count=5))

    results = await asyncio.gather(
        *[claim_task(i) for i in range(20)],
        *[insert_task(i) for i in range(6)],
    )
    claimed = [r for r in results[:20] if r is not None]
    msg_ids = [c.message_id for c in claimed]
    channel_ids = [c.channel_id for c in claimed]

    # Never exceed 10 channels, no duplicate messages, no duplicate channels
    assert 1 <= len(claimed) <= 10
    assert len(set(msg_ids)) == len(msg_ids)
    assert len(set(channel_ids)) == len(channel_ids)
