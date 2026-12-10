"""Live Rich console dashboard displaying channels, throughput, and latency during runs."""

from __future__ import annotations

import asyncio

from pgqueue.telemetry.collector import TelemetryCollector


class LiveDashboard:
    """Renders real-time terminal tables (10 channels, phase progress, RPS, OTP latency)."""

    def __init__(self, collector: TelemetryCollector) -> None:
        self._collector = collector

    async def run(self, stop_event: asyncio.Event, refresh_hz: float = 2.0) -> None:
        """Start rich.live rendering loop until stop_event is set."""
        raise NotImplementedError("TODO (Stage 4): Build Rich Live layout.")
