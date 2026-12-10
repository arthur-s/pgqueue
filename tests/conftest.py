"""Pytest fixtures for PostgreSQL connection pool and clean schema per test."""

from __future__ import annotations

import pytest


@pytest.fixture
def database_url() -> str:
    """Return local test PostgreSQL DSN (override via PGQUEUE_DATABASE_URL)."""
    return "postgresql://pgqueue:pgqueue@localhost:5433/pgqueue"
