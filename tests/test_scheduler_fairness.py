"""Integration tests for multi-tenant fairness, OTP priority, and VIP channel quotas."""

from __future__ import annotations

from datetime import timedelta

from pgqueue.db.repository import PostgresQueueRepository
from pgqueue.models import Lane, NewSmsMessage

LEASE = timedelta(seconds=30)


def _bulk(account_id: int, count: int) -> list[NewSmsMessage]:
    return [
        NewSmsMessage(
            account_id=account_id,
            phone=f"+7900000{i:04d}",
            body=f"bulk #{i}",
            lane=Lane.BULK,
        )
        for i in range(count)
    ]


def _tx(account_id: int, count: int) -> list[NewSmsMessage]:
    return [
        NewSmsMessage(
            account_id=account_id,
            phone=f"+7911000{i:04d}",
            body=f"OTP #{i}",
            lane=Lane.TRANSACTIONAL,
        )
        for i in range(count)
    ]


async def test_otp_not_blocked_by_large_bulk_batch(repo: PostgresQueueRepository) -> None:
    """Transactional SMS (Tier 0) must bypass a large bulk backlog immediately."""
    await repo.enqueue_batch(_bulk(account_id=3, count=500))
    # Occupy 8 channels with std_bulk_a (bursting across shared channels)
    for i in range(8):
        claimed = await repo.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        assert claimed is not None
        assert claimed.account_id == 3

    # Now 2 OTP SMS arrive from otp_service_1 (id=8) and otp_service_2 (id=9)
    await repo.enqueue_batch(_tx(account_id=8, count=1) + _tx(account_id=9, count=1))

    c9 = await repo.claim_next("w-8", LEASE, tx_reserved_channels=2)
    c10 = await repo.claim_next("w-9", LEASE, tx_reserved_channels=2)
    assert c9 is not None and c10 is not None
    assert {c9.account_id, c10.account_id} == {8, 9}
    assert c9.lane == Lane.TRANSACTIONAL and c10.lane == Lane.TRANSACTIONAL


async def test_standard_bulk_tenants_share_channels_fairly(repo: PostgresQueueRepository) -> None:
    """Two concurrent standard tenants should split channels evenly (50/50)."""
    await repo.enqueue_batch(_bulk(account_id=3, count=100))
    await repo.enqueue_batch(_bulk(account_id=4, count=100))

    claimed_accounts: list[int] = []
    for i in range(6):
        claimed = await repo.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        assert claimed is not None
        claimed_accounts.append(claimed.account_id)

    assert claimed_accounts.count(3) == 3
    assert claimed_accounts.count(4) == 3


async def test_vip_receives_guaranteed_channels_and_releases_when_idle(
    repo: PostgresQueueRepository,
) -> None:
    """VIP gets guaranteed_channels under contention and yields channels when idle."""
    # Part 1: VIP idle -> standard accounts use all 10 channels (work-conserving)
    for std_id in (3, 4, 5, 6, 7):
        await repo.enqueue_batch(_bulk(account_id=std_id, count=10))

    idle_vip_claims = []
    for i in range(10):
        c = await repo.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        assert c is not None
        idle_vip_claims.append(c)

    # All 10 channels utilized across the 5 standard accounts (2 each!)
    assert len(idle_vip_claims) == 10
    for std_id in (3, 4, 5, 6, 7):
        assert sum(1 for c in idle_vip_claims if c.account_id == std_id) == 2

    # Free 4 channels, then VIP-1 (guaranteed=3) submits a batch
    for c in idle_vip_claims[:4]:
        assert await repo.ack(c.message_id, c.channel_id, f"w-{idle_vip_claims.index(c)}")

    await repo.enqueue_batch(_bulk(account_id=1, count=20))

    vip_claims = []
    for i in range(4):
        c = await repo.claim_next(f"w-vip-{i}", LEASE, tx_reserved_channels=2)
        assert c is not None
        vip_claims.append(c)

    # First 3 of the 4 freed channels MUST go to VIP-1 immediately via Tier 1
    assert [c.account_id for c in vip_claims[:3]] == [1, 1, 1]


async def test_hard_dedicated_channel_serves_only_owner(
    db_pool,
    repo: PostgresQueueRepository,
) -> None:
    """A channel with dedicated_account_id must never serve another account."""
    async with db_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE sending_channels SET dedicated_account_id = 1 WHERE channel_id = 1"
            )
        await conn.commit()

    # Only standard account 3 has work; channel 1 is dedicated to account 1
    await repo.enqueue_batch(_bulk(account_id=3, count=20))

    claimed_channels: list[int] = []
    for i in range(10):
        c = await repo.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        if c is not None:
            claimed_channels.append(c.channel_id)

    # Standard account gets only the 9 shared channels (2..10), never channel 1
    assert len(claimed_channels) == 9
    assert 1 not in claimed_channels

    # Now VIP-1 enqueues 1 message -> it immediately gets its dedicated channel 1
    await repo.enqueue_batch(_bulk(account_id=1, count=1))
    vip_c = await repo.claim_next("w-vip", LEASE, tx_reserved_channels=2)
    assert vip_c is not None
    assert vip_c.channel_id == 1
    assert vip_c.account_id == 1


async def test_partial_index_used_for_active_lanes(db_pool, repo: PostgresQueueRepository) -> None:
    """Verify PostgreSQL uses idx_sms_queued_lane_acct_id instead of Seq Scan."""
    await repo.enqueue_batch(_bulk(account_id=3, count=5000))
    await repo.enqueue_batch(_tx(account_id=8, count=1))
    async with db_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("ANALYZE sms_messages")
            await cur.execute(
                """
                EXPLAIN
                SELECT m.id, m.phone, m.body
                FROM sms_messages m
                WHERE m.status = 'queued' AND m.lane = 1 AND m.account_id = 8
                ORDER BY m.lane ASC, m.account_id ASC, m.id ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            )
            dequeue_plan = "\n".join(row[0] for row in await cur.fetchall())

            await cur.execute(
                """
                EXPLAIN
                SELECT m.lane, m.account_id
                FROM sms_messages m
                WHERE m.status = 'queued'
                ORDER BY m.lane, m.account_id
                LIMIT 1
                """
            )
            loose_scan_plan = "\n".join(row[0] for row in await cur.fetchall())
        await conn.commit()

    assert "idx_sms_queued_lane_acct_id" in dequeue_plan
    assert "idx_sms_queued_lane_acct_id" in loose_scan_plan
