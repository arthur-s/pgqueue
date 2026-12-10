"""Application configuration loaded from environment variables / .env file."""

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for pgqueue workers, scheduler, gateway, and telemetry."""

    model_config = SettingsConfigDict(
        env_prefix="PGQUEUE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # PostgreSQL
    database_url: str = "postgresql://pgqueue:pgqueue@localhost:5433/pgqueue"
    db_pool_min_size: int = 4
    db_pool_max_size: int = 25

    # Scheduler / Queue
    channels_count: int = 10
    tx_reserved_channels: int = 2
    lease_seconds: int = 30
    reaper_interval_seconds: float = 5.0
    promoter_interval_seconds: float = 1.0

    # Mock SMS Gateway
    gateway_mean_latency_ms: float = 100.0
    gateway_transient_error_rate: float = 0.02
    gateway_permanent_error_rate: float = 0.005

    # Telemetry / Reports
    results_dir: Path = Path("results/runs")
