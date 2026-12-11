"""Unit tests for configuration ('auto' CPU channels, 2s delay), metrics math, and reporting."""

from __future__ import annotations

import csv
import gzip
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pgqueue.config import Settings
from pgqueue.telemetry.collector import compute_jains_fairness, compute_latency_stats
from pgqueue.telemetry.reporter import build_comparison_report, build_single_run_report
from pgqueue.telemetry.schema import LatencyStats, PhaseMeta, PhaseSummary, RunMetadata, RunSummary


def test_settings_auto_channels_and_default_2s_latency(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PGQUEUE_CHANNELS", raising=False)
    monkeypatch.delenv("PGQUEUE_GATEWAY_MEAN_LATENCY_MS", raising=False)
    s = Settings(_env_file=None)  # type: ignore[call-arg]

    expected_cpus = max(1, os.cpu_count() or 4)
    assert s.channels == "auto"
    assert s.effective_channels == expected_cpus
    assert s.effective_worker_concurrency == expected_cpus
    assert s.gateway_mean_latency_ms == 2000.0
    assert s.effective_db_pool_max_size >= expected_cpus + 10
    assert s.theoretical_capacity_rps == pytest.approx(expected_cpus / 2.0)


def test_settings_explicit_channels_override() -> None:
    s = Settings(
        _env_file=None,  # type: ignore[call-arg]
        channels=6,
        tx_reserved_channels=1,
        gateway_mean_latency_ms=3000.0,
    )
    assert s.effective_channels == 6
    assert s.effective_tx_reserved_channels == 1
    assert s.theoretical_capacity_rps == pytest.approx(2.0)


def test_latency_and_fairness_math() -> None:
    stats = compute_latency_stats([10.0, 20.0, 30.0, 40.0, 100.0])
    assert stats.count == 5
    assert stats.p50_ms == 30.0
    assert stats.p95_ms == 100.0
    assert stats.max_ms == 100.0
    assert stats.mean_ms == 40.0

    assert compute_jains_fairness([10.0, 10.0, 10.0]) == 1.0
    assert compute_jains_fairness([10.0, 0.0]) == pytest.approx(0.5)


def _create_synthetic_run(run_dir: Path, backend: str, otp_p95: float) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    started = datetime.now(UTC) - timedelta(seconds=120)
    meta = RunMetadata(
        run_id=f"20261210_000000_{backend}_smoke-2m",
        backend=backend,
        profile="smoke-2m",
        seed=42,
        channels_count=10,
        worker_concurrency=10,
        tx_reserved_channels=2,
        gateway_mean_latency_ms=2000.0,
        duration_sec=120,
        started_at=started,
        finished_at=started + timedelta(seconds=120),
        backend_version=f"{backend} test",
        phases=[
            PhaseMeta(index=1, name="baseline", start_sec=0, end_sec=60, description="p1"),
            PhaseMeta(
                index=2, name="noisy_neighbor_storm", start_sec=60, end_sec=120, description="p2"
            ),
        ],
    )
    (run_dir / "metadata.json").write_text(meta.model_dump_json(indent=2), encoding="utf-8")

    summary = RunSummary(
        total_enqueued=500,
        total_sent=485,
        total_retried=12,
        total_failed=5,
        total_dead=0,
        total_canceled=10,
        reclaimed_leases=1,
        elapsed_sec=120.0,
        avg_throughput_sms_per_sec=4.04,
        channel_utilization_pct=88.5,
        vip_guaranteed_sla_pct=97.2,
        bulk_jains_fairness_index=0.985,
        tx_queue_wait=LatencyStats(
            count=80,
            mean_ms=220,
            p50_ms=180,
            p95_ms=otp_p95,
            p99_ms=otp_p95 * 1.4,
            max_ms=otp_p95 * 2,
        ),
        vip_queue_wait=LatencyStats(
            count=150, mean_ms=1200, p50_ms=900, p95_ms=2400, p99_ms=3200, max_ms=4100
        ),
        bulk_queue_wait=LatencyStats(
            count=255, mean_ms=4500, p50_ms=3800, p95_ms=9200, p99_ms=11000, max_ms=12500
        ),
        claim_query_latency=LatencyStats(
            count=600, mean_ms=1.4, p50_ms=1.1, p95_ms=2.8, p99_ms=4.1, max_ms=8.0
        ),
        phase_summaries=[
            PhaseSummary(
                name="baseline",
                sent_count=180,
                avg_rps=3.0,
                avg_utilization_pct=60.0,
                tx_wait_p50_ms=120,
                tx_wait_p95_ms=300,
                tx_wait_p99_ms=450,
            ),
            PhaseSummary(
                name="noisy_neighbor_storm",
                sent_count=305,
                avg_rps=5.0,
                avg_utilization_pct=99.0,
                tx_wait_p50_ms=210,
                tx_wait_p95_ms=otp_p95,
                tx_wait_p99_ms=otp_p95 * 1.3,
            ),
        ],
        backend_health={"final_dead_tuples": 42, "final_table_size_mb": 0.45},
    )
    (run_dir / "summary.json").write_text(summary.model_dump_json(indent=2), encoding="utf-8")

    with (run_dir / "timeseries.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "elapsed_sec",
                "phase",
                "active_channels",
                "total_channels",
                "tx_channels_used",
                "vip_channels_used",
                "standard_channels_used",
                "tx_queue_depth",
                "bulk_queue_depth",
                "processing_count",
                "scheduled_count",
                "sent_rps",
                "enqueued_total",
                "sent_total",
                "claim_p95_ms",
                "pg_live_tuples",
                "pg_dead_tuples",
                "pg_table_size_mb",
                "pg_index_size_mb",
                "pg_active_connections",
                "pg_autovacuum_count",
            ]
        )
        for sec in range(0, 121, 10):
            phase = "baseline" if sec < 60 else "noisy_neighbor_storm"
            w.writerow(
                [
                    sec,
                    phase,
                    9,
                    10,
                    2,
                    3,
                    4,
                    1,
                    200 if sec >= 60 else 10,
                    9,
                    0,
                    4.5,
                    500,
                    sec * 4,
                    2.3,
                    500,
                    30,
                    0.4,
                    0.1,
                    8,
                    1,
                ]
            )

    with (run_dir / "per_account_timeseries.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "elapsed_sec",
                "phase",
                "account_id",
                "account_name",
                "tier",
                "guaranteed_channels",
                "in_flight",
                "queued_tx",
                "queued_bulk",
                "sent_total",
                "sent_delta",
            ]
        )
        for sec in range(0, 121, 10):
            w.writerow([sec, "baseline", 1, "vip_gold_1", "vip", 3, 3, 0, 50, sec * 2, 20])
            w.writerow([sec, "baseline", 3, "std_bulk_a", "standard", 0, 2, 0, 100, sec, 10])
            w.writerow([sec, "baseline", 4, "std_bulk_b", "standard", 0, 2, 0, 100, sec, 10])

    start_ms = int(started.timestamp() * 1000)
    with gzip.open(run_dir / "message_latencies.csv.gz", "wt", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "message_id",
                "account_id",
                "account_name",
                "tier",
                "lane",
                "phase",
                "enqueued_ms",
                "claimed_ms",
                "finished_ms",
                "queue_wait_ms",
                "send_latency_ms",
                "e2e_latency_ms",
                "status",
                "attempts",
                "channel_id",
            ]
        )
        for idx in range(1, 31):
            t_ms = start_ms + idx * 3500
            w.writerow(
                [
                    idx,
                    8,
                    "otp_service_1",
                    "standard",
                    1,
                    "noisy_neighbor_storm",
                    t_ms,
                    t_ms + 250,
                    t_ms + 2250,
                    250.0,
                    2000.0,
                    2250.0,
                    "sent",
                    1,
                    1,
                ]
            )


def test_single_and_comparison_report_generation(tmp_path: Path) -> None:
    run_pg = tmp_path / "run_pg"
    run_rmq = tmp_path / "run_rmq"
    _create_synthetic_run(run_pg, "postgres", otp_p95=450.0)
    _create_synthetic_run(run_rmq, "rabbitmq", otp_p95=1850.0)

    html = build_single_run_report(run_pg)
    assert html.exists()
    assert (run_pg / "report.md").exists()
    charts = list((run_pg / "charts").glob("*.png"))
    assert len(charts) == 5

    comp_html = build_comparison_report(run_pg, run_rmq, tmp_path / "compare")
    assert comp_html.exists()
    assert (tmp_path / "compare" / "comparison.md").exists()
    assert (tmp_path / "compare" / "charts" / "compare_latency.png").exists()


def test_cli_distributed_commands_registered() -> None:
    from typer.testing import CliRunner

    from pgqueue.cli import app

    runner = CliRunner()
    for args in (
        ["--help"],
        ["worker", "--help"],
        ["maintenance", "--help"],
        ["enqueue", "--help"],
        ["watch", "--help"],
        ["run", "--help"],
    ):
        result = runner.invoke(app, args)
        assert result.exit_code == 0, f"CLI failed for {args}: {result.output}"
