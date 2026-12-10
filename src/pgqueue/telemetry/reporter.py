"""Visual report generator producing standalone HTML, PNG charts, and Markdown summaries."""

from __future__ import annotations

from pathlib import Path


def build_single_run_report(run_dir: Path) -> Path:
    """Generate report.html, charts/*.png, and report.md from a single benchmark run."""
    raise NotImplementedError("TODO (Stage 5): Render Plotly HTML + Matplotlib PNGs + Markdown.")


def build_comparison_report(run_a: Path, run_b: Path, output_dir: Path) -> Path:
    """Generate side-by-side comparison report (e.g., PostgreSQL vs RabbitMQ)."""
    raise NotImplementedError("TODO (Stage 5): Render side-by-side backend comparison report.")
