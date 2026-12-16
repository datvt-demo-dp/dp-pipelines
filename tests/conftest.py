"""Shared fixtures."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolated_dlt_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keeps dlt's working directory and any .env out of the developer's home."""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    monkeypatch.setenv("DLT_PROJECT_DIR", str(tmp_path))
    for key in list(os.environ):
        if key.startswith("DP_"):
            monkeypatch.delenv(key, raising=False)
    monkeypatch.chdir(tmp_path)
    yield


@pytest.fixture
def appdb_dsn() -> str:
    """DSN of a Postgres with logical replication enabled, or skip."""
    dsn = os.environ.get("APPDB_DSN")
    if not dsn:
        pytest.skip("APPDB_DSN is not set; integration tests need a live Postgres.")
    return dsn
