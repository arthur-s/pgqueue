"""Backend-agnostic telemetry schema shared between pgqueue and future rabbitqueue runs.

Every benchmark run writes a self-contained directory:
    results/runs/<run_id>/
        metadata.json
        timeseries.csv
        per_account_timeseries.csv
        message_latencies.csv.gz
        summary.json
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class LatencyStats(BaseModel):
    """Exact latency percentiles computed from message_latencies.csv.gz."""

    count: int = 0
    mean_ms: float = 0.0
    p50_ms: float = 0.0
    p95_ms: float = 0.0
    p99_ms: float = 0.0
    max_ms: float = 0.0


class RunMetadata(BaseModel):
    """Static metadata recorded at run start (metadata.json)."""

    schema_version: str = "1.0"
    run_id: str
    backend: str = Field(description="Queue engine identifier: 'postgres' or 'rabbitmq'.")
    profile: str
    seed: int
    channels_count: int
    tx_reserved_channels: int
    duration_sec: int
    started_at: datetime
    finished_at: datetime | None = None
    backend_version: str | None = None
    python_version: str | None = None
    host_info: str | None = None


class RunSummary(BaseModel):
    """Final aggregated KPIs recorded at run completion (summary.json)."""

    total_enqueued: int = 0
    total_sent: int = 0
    total_retried: int = 0
    total_failed: int = 0
    total_dead: int = 0
    total_canceled: int = 0
    reclaimed_leases: int = 0

    avg_throughput_sms_per_sec: float = 0.0
    channel_utilization_pct: float = 0.0
    vip_guaranteed_sla_pct: float = 0.0
    bulk_jains_fairness_index: float = 0.0

    tx_queue_wait: LatencyStats = Field(default_factory=LatencyStats)
    bulk_queue_wait: LatencyStats = Field(default_factory=LatencyStats)
    vip_queue_wait: LatencyStats = Field(default_factory=LatencyStats)
    claim_query_latency: LatencyStats = Field(default_factory=LatencyStats)

    # Backend-specific health summary (e.g. Postgres dead tuples / bloat or RabbitMQ memory)
    backend_health: dict[str, float | int | str] = Field(default_factory=dict)
