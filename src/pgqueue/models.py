"""Core domain models shared across queue backends, workers, and load generators."""

from __future__ import annotations

from datetime import datetime
from enum import IntEnum, StrEnum

from pydantic import BaseModel, Field


class Lane(IntEnum):
    """Traffic priority class."""

    TRANSACTIONAL = 1
    BULK = 2


class MessageStatus(StrEnum):
    """SMS lifecycle states."""

    SCHEDULED = "scheduled"
    QUEUED = "queued"
    PROCESSING = "processing"
    SENT = "sent"
    FAILED = "failed"
    DEAD = "dead"
    CANCELED = "canceled"


class AccountTier(StrEnum):
    """Account QoS tier."""

    STANDARD = "standard"
    VIP = "vip"


class AccountConfig(BaseModel):
    """Tenant QoS policy and scheduling parameters."""

    id: int
    name: str
    tier: AccountTier = AccountTier.STANDARD
    guaranteed_channels: int = 0
    max_channels: int = 3
    burst_allowed: bool = True
    weight: float = Field(default=1.0, gt=0.0)


class NewSmsMessage(BaseModel):
    """Payload for enqueuing a single SMS."""

    account_id: int
    phone: str
    body: str
    lane: Lane = Lane.BULK
    campaign_id: int | None = None
    max_attempts: int = 3
    available_at: datetime | None = None


class ClaimedSms(BaseModel):
    """SMS leased to a worker on a specific sending channel."""

    channel_id: int
    message_id: int
    account_id: int
    lane: Lane
    phone: str
    body: str
    attempts: int
    enqueued_at: datetime
    claimed_at: datetime


class QueueSnapshot(BaseModel):
    """Point-in-time summary of queue depths and active channels."""

    active_channels: int
    tx_channels_used: int
    vip_channels_used: int
    standard_channels_used: int
    tx_queue_depth: int
    bulk_queue_depth: int
    processing_count: int
    scheduled_count: int
