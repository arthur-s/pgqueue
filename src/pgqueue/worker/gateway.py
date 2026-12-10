"""Simulated external SMS gateway with realistic latency, errors, and chaos toggles."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from pgqueue.models import ClaimedSms


class SendOutcome(StrEnum):
    """Result of an SMS provider delivery attempt."""

    SENT = "sent"
    TRANSIENT_ERROR = "transient_error"
    PERMANENT_ERROR = "permanent_error"
    SIMULATED_CRASH = "simulated_crash"


@dataclass(slots=True)
class SendResult:
    """Outcome and measured latency of sending one SMS."""

    outcome: SendOutcome
    latency_ms: float
    error_message: str | None = None


class MockSmsGateway:
    """Async SMS gateway emulator supporting latency distributions and chaos injection."""

    def __init__(
        self,
        mean_latency_ms: float = 100.0,
        transient_error_rate: float = 0.02,
        permanent_error_rate: float = 0.005,
        seed: int = 42,
    ) -> None:
        self.mean_latency_ms = mean_latency_ms
        self.transient_error_rate = transient_error_rate
        self.permanent_error_rate = permanent_error_rate
        self.seed = seed

    def set_chaos(
        self,
        *,
        transient_error_rate: float | None = None,
        crash_rate: float = 0.0,
    ) -> None:
        """Dynamically adjust error/crash injection rates during Phase 4 chaos testing."""
        raise NotImplementedError("TODO (Stage 2): Adjust chaos parameters.")

    async def send(self, sms: ClaimedSms) -> SendResult:
        """Simulate sending an SMS over network (must run outside any DB transaction)."""
        raise NotImplementedError("TODO (Stage 2): Simulate latency and error outcomes.")
