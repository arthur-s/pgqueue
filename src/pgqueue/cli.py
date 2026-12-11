"""Command-line interface for pgqueue."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import platform
import random
import signal
import socket
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import typer
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

from pgqueue.config import Settings
from pgqueue.db.listener import WakeupListener
from pgqueue.db.pool import (
    apply_sql_migrations,
    create_pool,
    get_postgres_version,
    reset_database,
    sync_runtime_configuration,
)
from pgqueue.db.repository import PostgresQueueRepository
from pgqueue.loadgen.generator import LoadGenerator
from pgqueue.loadgen.profiles import get_profile
from pgqueue.models import ClaimedSms, Lane, NewSmsMessage
from pgqueue.telemetry.collector import TelemetryCollector
from pgqueue.telemetry.dashboard import LiveDashboard
from pgqueue.telemetry.reporter import build_comparison_report, build_single_run_report
from pgqueue.telemetry.schema import PhaseMeta, RunMetadata
from pgqueue.worker.gateway import MockSmsGateway, SendResult
from pgqueue.worker.maintenance import run_promoter_loop, run_reaper_loop
from pgqueue.worker.runner import WorkerPool

app = typer.Typer(
    name="pgqueue",
    help="Multi-tenant fair SMS queue on PostgreSQL with load testing & reporting.",
    no_args_is_help=True,
)
db_app = typer.Typer(help="Database schema, migrations, and seed commands.")
app.add_typer(db_app, name="db")

console = Console()


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)


def _build_settings(
    *,
    channels: str | None = None,
    latency_ms: float | None = None,
    load_scale: float | None = None,
) -> Settings:
    overrides: dict[str, object] = {}
    if channels is not None:
        overrides["channels"] = channels
    if latency_ms is not None:
        overrides["gateway_mean_latency_ms"] = latency_ms
    if load_scale is not None:
        overrides["load_scale"] = load_scale
    return Settings(**overrides)  # type: ignore[arg-type]


@app.command("config")
def show_config() -> None:
    """Display effective resolved configuration (including 'auto' CPU-based settings)."""
    s = Settings()
    table = Table(title="Effective pgqueue Configuration")
    table.add_column("Setting", style="bold cyan")
    table.add_column("Configured", style="white")
    table.add_column("Effective Value", style="bold green")

    table.add_row("database_url", s.database_url, s.database_url)
    table.add_row(
        "channels",
        str(s.channels),
        f"{s.effective_channels} (host CPUs={os.cpu_count()})",
    )
    table.add_row(
        "worker_concurrency",
        str(s.worker_concurrency),
        str(s.effective_worker_concurrency),
    )
    table.add_row(
        "tx_reserved_channels",
        str(s.tx_reserved_channels),
        str(s.effective_tx_reserved_channels),
    )
    table.add_row(
        "vip1_guaranteed_channels",
        str(s.vip1_guaranteed_channels),
        str(s.effective_vip1_guaranteed_channels),
    )
    table.add_row(
        "vip2_guaranteed_channels",
        str(s.vip2_guaranteed_channels),
        str(s.effective_vip2_guaranteed_channels),
    )
    table.add_row(
        "standard_max_channels",
        str(s.standard_max_channels),
        str(s.effective_standard_max_channels),
    )
    table.add_row("burst_allowed", str(s.burst_allowed), str(s.burst_allowed))
    table.add_row(
        "db_pool_min / max",
        f"{s.db_pool_min_size} / {s.db_pool_max_size}",
        f"{s.db_pool_min_size} / {s.effective_db_pool_max_size}",
    )
    table.add_row(
        "gateway_mean_latency_ms",
        f"{s.gateway_mean_latency_ms:.0f} ms",
        f"{s.gateway_mean_latency_ms:.0f} ms (±{s.gateway_latency_jitter_pct * 100:.0f}%)",
    )
    table.add_row(
        "theoretical_capacity",
        "channels / mean_latency",
        (
            f"{s.theoretical_capacity_rps:.2f} SMS/sec "
            f"(~{s.theoretical_capacity_rps * 3600:,.0f} SMS/hr)"
        ),
    )
    table.add_row("lease_seconds", str(s.lease_seconds), f"{s.lease_seconds}s")
    table.add_row("load_scale", str(s.load_scale), str(s.load_scale))
    table.add_row("results_dir", str(s.results_dir), str(s.results_dir))
    console.print(table)


@db_app.command("init")
def db_init(
    channels: str | None = typer.Option(None, help="Override PGQUEUE_CHANNELS (int or 'auto')."),
) -> None:
    """Apply SQL migrations and synchronize channels & benchmark accounts."""
    settings = _build_settings(channels=channels)

    async def _run() -> None:
        async with create_pool(
            settings.database_url,
            min_size=1,
            max_size=4,
        ) as pool:
            applied = await apply_sql_migrations(pool)
            await sync_runtime_configuration(pool, settings, truncate_messages=False)
        console.print(
            f"[green]Initialized PostgreSQL[/green] ({', '.join(applied)}), "
            f"channels={settings.effective_channels}, "
            f"tx_reserved={settings.effective_tx_reserved_channels}, "
            f"vip1_guaranteed={settings.effective_vip1_guaranteed_channels}, "
            f"vip2_guaranteed={settings.effective_vip2_guaranteed_channels}."
        )

    asyncio.run(_run())


@db_app.command("reset")
def db_reset(
    channels: str | None = typer.Option(None, help="Override PGQUEUE_CHANNELS (int or 'auto')."),
) -> None:
    """Drop and recreate all queue tables, functions, and seed data."""
    settings = _build_settings(channels=channels)

    async def _run() -> None:
        async with create_pool(
            settings.database_url,
            min_size=1,
            max_size=4,
        ) as pool:
            applied = await reset_database(pool)
            await sync_runtime_configuration(pool, settings, truncate_messages=False)
        console.print(
            f"[green]Reset PostgreSQL[/green] ({', '.join(applied)}), "
            f"channels={settings.effective_channels}."
        )

    asyncio.run(_run())


@app.command("worker")
def run_worker(
    worker_id: str | None = typer.Option(
        None,
        help="Worker prefix identifier (default: container/host hostname).",
    ),
    concurrency: int | None = typer.Option(None, help="Async worker count (default: auto/config)."),
    latency_ms: float | None = typer.Option(None, help="Override mock SMS send delay (ms)."),
    with_maintenance: bool = typer.Option(
        True,
        help="Also run Reaper and Promoter background loops in this process.",
    ),
) -> None:
    """Run standalone worker pool (supports multiple processes or scaled Docker containers)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger("pgqueue.worker")
    settings = _build_settings(latency_ms=latency_ms)
    eff_worker_id = worker_id or socket.gethostname()
    eff_concurrency = concurrency or settings.effective_worker_concurrency

    def _log_delivery(
        sms: ClaimedSms,
        result: SendResult,
        final_status: str,
        _finished_at: datetime,
    ) -> None:
        lane_name = "TX" if sms.lane == Lane.TRANSACTIONAL else "BULK"
        logger.info(
            "[%s] ch=%d acct=%d lane=%s msg=%d status=%s latency=%.0fms",
            eff_worker_id,
            sms.channel_id,
            sms.account_id,
            lane_name,
            sms.message_id,
            final_status,
            result.latency_ms,
        )

    async def _run() -> None:
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)

        async with create_pool(
            settings.database_url,
            min_size=settings.db_pool_min_size,
            max_size=max(settings.effective_db_pool_max_size, eff_concurrency + 6),
        ) as pool:
            repo = PostgresQueueRepository(pool)
            listener = WakeupListener(settings.database_url)
            gateway = MockSmsGateway(
                mean_latency_ms=settings.gateway_mean_latency_ms,
                latency_jitter_pct=settings.gateway_latency_jitter_pct,
                min_latency_ms=settings.gateway_min_latency_ms,
                max_latency_ms=settings.gateway_max_latency_ms,
                transient_error_rate=settings.gateway_transient_error_rate,
                permanent_error_rate=settings.gateway_permanent_error_rate,
                seed=hash(eff_worker_id),
            )
            workers = WorkerPool(
                repo,
                gateway,
                listener,
                worker_prefix=eff_worker_id,
                concurrency=eff_concurrency,
                lease_duration=timedelta(seconds=settings.lease_seconds),
                tx_reserved_channels=settings.effective_tx_reserved_channels,
                retry_base_backoff_seconds=settings.retry_base_backoff_seconds,
                poll_fallback_seconds=settings.poll_fallback_seconds,
                contention_jitter_ms=settings.claim_contention_jitter_ms,
                on_delivery=_log_delivery,
            )
            logger.info(
                "Starting worker '%s' (concurrency=%d, global_channels=%d, "
                "gateway_delay=%.0fms, maintenance=%s)",
                eff_worker_id,
                eff_concurrency,
                settings.effective_channels,
                settings.gateway_mean_latency_ms,
                with_maintenance,
            )
            tasks = [
                asyncio.create_task(listener.run(stop_event)),
                asyncio.create_task(workers.run(stop_event)),
            ]
            if with_maintenance:
                tasks.append(
                    asyncio.create_task(
                        run_reaper_loop(
                            repo,
                            stop_event,
                            interval_seconds=settings.reaper_interval_seconds,
                            retry_backoff=timedelta(seconds=settings.retry_base_backoff_seconds),
                        )
                    )
                )
                tasks.append(
                    asyncio.create_task(
                        run_promoter_loop(
                            repo,
                            stop_event,
                            interval_seconds=settings.promoter_interval_seconds,
                        )
                    )
                )
            await asyncio.gather(*tasks)

    asyncio.run(_run())


@app.command("maintenance")
def run_maintenance() -> None:
    """Run dedicated background Reaper (lease recovery) and Promoter (scheduled -> queued)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger("pgqueue.maintenance")
    settings = Settings()

    async def _run() -> None:
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)

        async with create_pool(settings.database_url, min_size=2, max_size=6) as pool:
            repo = PostgresQueueRepository(pool)
            logger.info(
                "Starting maintenance service (reaper=%.1fs, promoter=%.1fs)",
                settings.reaper_interval_seconds,
                settings.promoter_interval_seconds,
            )
            await asyncio.gather(
                run_reaper_loop(
                    repo,
                    stop_event,
                    interval_seconds=settings.reaper_interval_seconds,
                    retry_backoff=timedelta(seconds=settings.retry_base_backoff_seconds),
                ),
                run_promoter_loop(
                    repo,
                    stop_event,
                    interval_seconds=settings.promoter_interval_seconds,
                ),
            )

    asyncio.run(_run())


@app.command("enqueue")
def enqueue_messages(
    account_id: int = typer.Option(
        3, "--account", "-a", help="Account ID (1-2 VIP, 3-7 bulk, 8-17 OTP)."
    ),
    count: int = typer.Option(10, "--count", "-c", min=1, help="Number of SMS to enqueue."),
    lane: str = typer.Option("bulk", "--lane", "-l", help="Traffic lane: 'tx' or 'bulk'."),
    campaign_id: int | None = typer.Option(None, help="Optional campaign ID for bulk tracking."),
) -> None:
    """Enqueue a batch of SMS into PostgreSQL (handy with distributed worker containers)."""
    lane_clean = lane.strip().lower()
    if lane_clean in ("tx", "transactional", "1"):
        lane_enum = Lane.TRANSACTIONAL
    elif lane_clean in ("bulk", "2"):
        lane_enum = Lane.BULK
    else:
        console.print(f"[red]Invalid lane '{lane}'. Use 'tx' or 'bulk'.[/red]")
        raise typer.Exit(code=1)

    settings = Settings()
    rng = random.Random()
    batch = [
        NewSmsMessage(
            account_id=account_id,
            campaign_id=campaign_id,
            lane=lane_enum,
            phone=f"+79{rng.randint(100000000, 999999999)}",
            body=f"[{'OTP' if lane_enum == Lane.TRANSACTIONAL else 'BULK'}] Manual msg #{i + 1}",
            max_attempts=settings.max_attempts,
        )
        for i in range(count)
    ]

    async def _run() -> int:
        async with create_pool(settings.database_url, min_size=1, max_size=4) as pool:
            repo = PostgresQueueRepository(pool)
            return await repo.enqueue_batch(batch)

    inserted = asyncio.run(_run())
    console.print(
        f"[green]Enqueued {inserted:,} SMS[/green] "
        f"(account={account_id}, lane={lane_enum.name}, campaign_id={campaign_id})."
    )


@app.command("watch")
def watch_queue(
    refresh_hz: float = typer.Option(2.0, help="Dashboard refresh rate (Hz)."),
) -> None:
    """Live terminal monitor for channels, worker containers, and queues (read-only)."""
    settings = Settings()

    async def _run() -> None:
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)

        async with create_pool(settings.database_url, min_size=1, max_size=4) as pool:
            repo = PostgresQueueRepository(pool)
            interval = 1.0 / max(0.5, refresh_hz)

            def _build_view(snap, health, counts):
                ch_table = Table(title="Sending Channels (Global Pool)", expand=True)
                ch_table.add_column("CH", justify="right", style="cyan", width=4)
                ch_table.add_column("Account", style="white")
                ch_table.add_column("Tier", width=8)
                ch_table.add_column("Lane", width=6)
                ch_table.add_column("Worker / Container", style="yellow")
                ch_table.add_column("Msg ID", justify="right", width=9)

                for ch in snap.channels:
                    if ch.message_id is None:
                        ch_table.add_row(str(ch.channel_id), "[dim]idle[/dim]", "-", "-", "-", "-")
                    else:
                        t_style = "bold gold1" if ch.account_tier == "vip" else "white"
                        l_label = (
                            "[bold green]TX[/bold green]"
                            if ch.lane == Lane.TRANSACTIONAL
                            else "[blue]BULK[/blue]"
                        )
                        ch_table.add_row(
                            str(ch.channel_id),
                            f"[{t_style}]{ch.account_name or ch.account_id}[/{t_style}]",
                            f"[{t_style}]{ch.account_tier or '-'}[/{t_style}]",
                            l_label,
                            ch.worker_id or "-",
                            str(ch.message_id),
                        )

                summary_line = (
                    f"Active: [bold cyan]{snap.active_channels}/{snap.total_channels}[/bold cyan]"
                    f" | Queued TX/Bulk/Retry: [bold]{snap.tx_queue_depth}/{snap.bulk_queue_depth}/"
                    f"{snap.scheduled_count}[/bold] | "
                    f"Sent: [bold green]{counts.get('sent', 0):,}[/bold green] | "
                    f"Failed/Dead: {counts.get('failed', 0)}/{counts.get('dead', 0)} | "
                    f"PG Dead Tuples: {health.dead_tuples:,}"
                )
                return Panel(
                    ch_table, title="pgqueue watch", subtitle=summary_line, border_style="cyan"
                )

            snap = await repo.get_snapshot()
            health = await repo.get_health_stats()
            counts = await repo.get_status_counts()
            with Live(_build_view(snap, health, counts), refresh_per_second=refresh_hz) as live:
                while not stop_event.is_set():
                    snap = await repo.get_snapshot()
                    health = await repo.get_health_stats()
                    counts = await repo.get_status_counts()
                    live.update(_build_view(snap, health, counts))
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop_event.wait(), timeout=interval)

    asyncio.run(_run())


@app.command("run")
def run_benchmark(
    profile: str = typer.Option(
        "smoke-2m",
        help="Load profile: smoke-2m, demo-10m, or soak-1h.",
    ),
    channels: str | None = typer.Option(
        None,
        help="Override PGQUEUE_CHANNELS (integer or 'auto' for CPU count).",
    ),
    latency_ms: float | None = typer.Option(
        None,
        help="Override mean SMS gateway delay in ms (default from config: 2000ms).",
    ),
    load_scale: float | None = typer.Option(
        None,
        help="Override load multiplier relative to channel capacity (default: 1.0).",
    ),
    seed: int = typer.Option(42, help="Deterministic RNG seed for reproducible runs."),
    no_tui: bool = typer.Option(False, help="Disable live Rich dashboard (structured logs mode)."),
    skip_report: bool = typer.Option(False, help="Skip automatic report generation at end."),
    no_reset: bool = typer.Option(False, help="Do not truncate sms_messages before run."),
    external_workers: bool = typer.Option(
        False,
        help="Use external/Docker worker containers instead of spawning in-process workers.",
    ),
) -> None:
    """Run full local load test (workers + maintenance + load generator + telemetry + report)."""
    settings = _build_settings(channels=channels, latency_ms=latency_ms, load_scale=load_scale)
    load_profile = get_profile(profile)

    if no_tui:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    else:
        logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")

    async def _run() -> None:
        stop_event = asyncio.Event()
        loadgen_stop = asyncio.Event()
        _install_signal_handlers(loadgen_stop)

        # Ctrl+C stops load generation cleanly first; second Ctrl+C stops everything immediately
        started_at = datetime.now(UTC)
        run_id = f"{started_at.strftime('%Y%m%d_%H%M%S')}_postgres_{load_profile.name}"
        run_dir = settings.results_dir / run_id

        pg_version = await get_postgres_version(settings.database_url)

        async with create_pool(
            settings.database_url,
            min_size=settings.db_pool_min_size,
            max_size=settings.effective_db_pool_max_size,
        ) as pool:
            await apply_sql_migrations(pool)
            await sync_runtime_configuration(pool, settings, truncate_messages=not no_reset)

            repo = PostgresQueueRepository(pool)
            accounts = await repo.get_accounts()
            listener = WakeupListener(settings.database_url)

            metadata = RunMetadata(
                run_id=run_id,
                backend="postgres",
                profile=load_profile.name,
                seed=seed,
                channels_count=settings.effective_channels,
                worker_concurrency=settings.effective_worker_concurrency,
                tx_reserved_channels=settings.effective_tx_reserved_channels,
                gateway_mean_latency_ms=settings.gateway_mean_latency_ms,
                load_scale=settings.load_scale,
                duration_sec=load_profile.duration_sec,
                started_at=started_at,
                backend_version=f"PostgreSQL {pg_version}",
                python_version=sys.version.split()[0],
                host_info=f"{platform.system()} {platform.machine()} ({os.cpu_count()} CPUs)",
                phases=[
                    PhaseMeta(
                        index=p.index,
                        name=p.name,
                        start_sec=p.start_sec,
                        end_sec=p.end_sec,
                        description=p.description,
                    )
                    for p in load_profile.phases
                ],
            )

            collector = TelemetryCollector(
                run_dir,
                metadata,
                repo,
                accounts,
                sample_interval_sec=settings.metrics_sample_interval_seconds,
                per_account_interval_sec=settings.per_account_sample_interval_seconds,
            )
            await collector.start()

            gateway = MockSmsGateway(
                mean_latency_ms=settings.gateway_mean_latency_ms,
                latency_jitter_pct=settings.gateway_latency_jitter_pct,
                min_latency_ms=settings.gateway_min_latency_ms,
                max_latency_ms=settings.gateway_max_latency_ms,
                transient_error_rate=settings.gateway_transient_error_rate,
                permanent_error_rate=settings.gateway_permanent_error_rate,
                seed=seed,
            )
            workers = WorkerPool(
                repo,
                gateway,
                listener,
                worker_prefix="bench-w",
                concurrency=settings.effective_worker_concurrency,
                lease_duration=timedelta(seconds=settings.lease_seconds),
                tx_reserved_channels=settings.effective_tx_reserved_channels,
                retry_base_backoff_seconds=settings.retry_base_backoff_seconds,
                poll_fallback_seconds=settings.poll_fallback_seconds,
                contention_jitter_ms=settings.claim_contention_jitter_ms,
                accounts=accounts,
                on_claim_latency=collector.record_claim_latency,
                on_delivery=collector.record_delivery,
                on_simulated_crash=collector.record_simulated_crash,
            )
            generator = LoadGenerator(
                repo,
                gateway,
                load_profile,
                settings,
                seed=seed,
                on_phase_change=collector.set_phase,
                on_enqueued=collector.record_enqueued,
                on_canceled=collector.record_canceled,
            )

            bg_tasks: list[asyncio.Task[None]] = [
                asyncio.create_task(collector.run_sampler(stop_event), name="sampler"),
            ]
            if not external_workers:
                bg_tasks.extend(
                    [
                        asyncio.create_task(listener.run(stop_event), name="listener"),
                        asyncio.create_task(workers.run(stop_event), name="workers"),
                        asyncio.create_task(
                            run_reaper_loop(
                                repo,
                                stop_event,
                                interval_seconds=settings.reaper_interval_seconds,
                                retry_backoff=timedelta(
                                    seconds=settings.retry_base_backoff_seconds
                                ),
                                on_reclaim=collector.record_reclaimed,
                            ),
                            name="reaper",
                        ),
                        asyncio.create_task(
                            run_promoter_loop(
                                repo,
                                stop_event,
                                interval_seconds=settings.promoter_interval_seconds,
                            ),
                            name="promoter",
                        ),
                    ]
                )
            if not no_tui:
                dashboard = LiveDashboard(collector)
                bg_tasks.append(asyncio.create_task(dashboard.run(stop_event), name="dashboard"))

            try:
                await generator.run(loadgen_stop)

                # Wait briefly for remaining queued/scheduled/processing messages to drain cleanly
                if not loadgen_stop.is_set():
                    drain_deadline = (
                        asyncio.get_running_loop().time() + settings.drain_timeout_seconds
                    )
                    while asyncio.get_running_loop().time() < drain_deadline:
                        counts = await repo.get_status_counts()
                        pending = (
                            counts.get("queued", 0)
                            + counts.get("scheduled", 0)
                            + counts.get("processing", 0)
                        )
                        if pending == 0:
                            break
                        try:
                            await asyncio.wait_for(loadgen_stop.wait(), timeout=1.0)
                            break
                        except TimeoutError:
                            pass
            finally:
                stop_event.set()
                await asyncio.gather(*bg_tasks, return_exceptions=True)

            summary = await collector.finalize()

        console.print(
            f"\n[bold green]Benchmark finished![/bold green] "
            f"Artifacts saved to: [cyan]{run_dir}[/cyan]"
        )
        console.print(
            f"Sent: [bold]{summary.total_sent:,}[/bold] / {summary.total_enqueued:,}  |  "
            f"OTP Wait p50/p95/p99: [bold]{summary.tx_queue_wait.p50_ms:.0f} / "
            f"{summary.tx_queue_wait.p95_ms:.0f} / "
            f"{summary.tx_queue_wait.p99_ms:.0f} ms[/bold]  |  "
            f"VIP SLA: [bold]{summary.vip_guaranteed_sla_pct:.1f}%[/bold]  |  "
            f"Fairness: [bold]{summary.bulk_jains_fairness_index:.4f}[/bold]"
        )

        if not skip_report:
            report_path = build_single_run_report(run_dir)
            console.print(f"Visual report generated: [bold cyan]{report_path}[/bold cyan]")

    asyncio.run(_run())


@app.command("report")
def generate_report(
    run_dir: Path = typer.Argument(..., help="Path to a benchmark run directory."),
) -> None:
    """Generate standalone HTML report, PNG charts, and Markdown summary."""
    if not (run_dir / "metadata.json").exists():
        console.print(f"[red]Error:[/red] '{run_dir}' does not contain metadata.json")
        raise typer.Exit(code=1)
    report_html = build_single_run_report(run_dir)
    console.print(f"[green]Report generated:[/green] {report_html}")
    console.print(f"[green]Markdown summary:[/green] {run_dir / 'report.md'}")


@app.command("compare")
def compare_runs(
    run_a: Path = typer.Argument(..., help="First benchmark run directory (e.g. pgqueue)."),
    run_b: Path = typer.Argument(..., help="Second benchmark run directory (e.g. rabbitqueue)."),
    output_dir: Path = typer.Option(
        Path("results/comparison"),
        help="Output directory for side-by-side HTML/Markdown comparison report.",
    ),
) -> None:
    """Compare two benchmark runs (e.g., PostgreSQL vs RabbitMQ) side by side."""
    html_path = build_comparison_report(run_a, run_b, output_dir)
    console.print(f"[green]Comparison report generated:[/green] {html_path}")
    console.print(f"[green]Markdown summary:[/green] {output_dir / 'comparison.md'}")
