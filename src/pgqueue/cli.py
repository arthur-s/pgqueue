"""Command-line interface for pgqueue."""

from __future__ import annotations

from pathlib import Path

import typer
from rich.console import Console

app = typer.Typer(
    name="pgqueue",
    help="Multi-tenant fair SMS queue on PostgreSQL with load testing & reporting.",
    no_args_is_help=True,
)
db_app = typer.Typer(help="Database schema, migrations, and seed commands.")
app.add_typer(db_app, name="db")

console = Console()


@db_app.command("init")
def db_init() -> None:
    """Apply SQL migrations and seed channels/accounts."""
    console.print("[yellow]TODO (Stage 1):[/yellow] Apply sql/001..003 migrations.")
    raise typer.Exit(code=1)


@db_app.command("reset")
def db_reset() -> None:
    """Drop and recreate all queue tables and seed data."""
    console.print("[yellow]TODO (Stage 1):[/yellow] Reset database schema and seed data.")
    raise typer.Exit(code=1)


@app.command("worker")
def run_worker(
    concurrency: int = typer.Option(10, help="Number of concurrent async worker tasks."),
    worker_id: str = typer.Option("worker-1", help="Unique worker instance identifier."),
) -> None:
    """Run standalone worker pool (supports multiple processes sharing global channels)."""
    console.print(
        f"[yellow]TODO (Stage 2):[/yellow] Start worker '{worker_id}' "
        f"with concurrency={concurrency}."
    )
    raise typer.Exit(code=1)


@app.command("run")
def run_benchmark(
    profile: str = typer.Option(
        "smoke-2m",
        help="Load profile: smoke-2m, demo-10m, or soak-1h.",
    ),
    seed: int = typer.Option(42, help="Deterministic RNG seed for reproducible comparison."),
    no_tui: bool = typer.Option(False, help="Disable live Rich dashboard (log mode)."),
) -> None:
    """Run full local load test (workers + maintenance + load generator + telemetry)."""
    console.print(
        f"[yellow]TODO (Stage 4):[/yellow] Run benchmark profile='{profile}' "
        f"(seed={seed}, no_tui={no_tui})."
    )
    raise typer.Exit(code=1)


@app.command("report")
def generate_report(
    run_dir: Path = typer.Argument(..., help="Path to a benchmark run directory."),
) -> None:
    """Generate standalone HTML report, PNG charts, and Markdown summary."""
    console.print(f"[yellow]TODO (Stage 5):[/yellow] Generate report from '{run_dir}'.")
    raise typer.Exit(code=1)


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
    console.print(
        f"[yellow]TODO (Stage 5):[/yellow] Compare '{run_a}' vs '{run_b}' -> '{output_dir}'."
    )
    raise typer.Exit(code=1)
