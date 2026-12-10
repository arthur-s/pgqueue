"""Deterministic multi-phase load test profiles (smoke-2m, demo-10m, soak-1h)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LoadPhase:
    """Single phase within a scripted benchmark timeline."""

    name: str
    start_sec: int
    end_sec: int
    description: str
    otp_rps: float
    bulk_wave_size: int = 0
    vip_active: bool = False
    chaos_enabled: bool = False


@dataclass(frozen=True, slots=True)
class LoadProfile:
    """Complete benchmark scenario definition (reusable for pgqueue and rabbitqueue)."""

    name: str
    duration_sec: int
    phases: tuple[LoadPhase, ...]


def get_profile(name: str) -> LoadProfile:
    """Return a named benchmark profile: 'smoke-2m', 'demo-10m', or 'soak-1h'."""
    raise NotImplementedError(f"TODO (Stage 4): Build LoadProfile definitions for '{name}'.")
