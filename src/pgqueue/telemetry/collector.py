"""Streaming telemetry collector writing CSV/JSON/gzip artifacts during load tests."""

from __future__ import annotations

import asyncio
from pathlib import Path

from pgqueue.telemetry.schema import RunMetadata, RunSummary


class TelemetryCollector:
    """Buffers per-message events to gzip CSV and samples periodic timeseries snapshots."""

    def __init__(self, run_dir: Path, metadata: RunMetadata) -> None:
        self.run_dir = run_dir
        self.metadata = metadata

    async def start(self) -> None:
        """Create run directory, write initial metadata.json, and open CSV writers."""
        raise NotImplementedError("TODO (Stage 4): Initialize streaming metric writers.")

    def record_message_event(
        self,
        *,
        message_id: int,
        account_id: int,
        tier: str,
        lane: int,
        enqueued_ms: int,
        claimed_ms: int,
        finished_ms: int,
        status: str,
        attempts: int,
        channel_id: int,
    ) -> None:
        """Record one completed/failed SMS delivery for exact percentile calculation."""
        raise NotImplementedError("TODO (Stage 4): Append event to message_latencies.csv.gz.")

    async def run_sampler(self, stop_event: asyncio.Event, interval_sec: float = 1.0) -> None:
        """Periodically sample global, per-account, and PostgreSQL health timeseries."""
        raise NotImplementedError("TODO (Stage 4): Sample timeseries.csv & pg_stat_* metrics.")

    async def finalize(self) -> RunSummary:
        """Flush files, compute RunSummary KPIs, and write summary.json."""
        raise NotImplementedError("TODO (Stage 4): Compute KPIs and save summary.json.")
