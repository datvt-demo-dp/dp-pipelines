"""End-to-end advertising ingestion: mock API -> dlt source -> landing zone.

Drives the real FastAPI application in-process and lands into DuckDB, so the
source, the pagination, the cursor state and the append-only landing are all
exercised together. Needs nothing external, so it runs in every test job.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient

from dataplatform.ingestion.pipelines import run_ads_api
from dataplatform.ingestion.settings import Settings
from dataplatform.ingestion.sources.ads_api import AdsApiClient
from dataplatform.mock_ads_api import app as api_module
from dataplatform.mock_ads_api.models import AdsSimulation

API_KEY = "test-key"


@pytest.fixture
def api() -> Iterator[TestClient]:
    api_module.config.api_key = API_KEY
    api_module.config.rate_limit_rate = 0.0
    api_module.config.failure_rate = 0.0
    api_module.config.tick_seconds = 0
    api_module.simulation = AdsSimulation(seed=5, campaign_count=6, history_days=15)
    with TestClient(api_module.app, base_url="http://ads.test") as client:
        yield client


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        environment="local",
        destination="duckdb",
        duckdb_path=str(tmp_path / "warehouse.duckdb"),
        landing_schema="landing",
        ads_api_base_url="http://ads.test",
        ads_api_key=API_KEY,
        ads_api_page_size=5,
    )


def _client(api: TestClient) -> AdsApiClient:
    """An API client whose transport is the in-process FastAPI app."""
    return AdsApiClient(
        base_url="http://ads.test",
        api_key=API_KEY,
        page_size=5,
        session=api,  # type: ignore[arg-type]
        sleep=lambda _seconds: None,
    )


def _rows(settings: Settings, sql: str) -> list[dict[str, Any]]:
    with duckdb.connect(settings.duckdb_path, read_only=True) as connection:
        relation = connection.sql(sql)
        return [dict(zip(relation.columns, row, strict=True)) for row in relation.fetchall()]


def test_campaigns_and_stats_both_land(api: TestClient, settings: Settings) -> None:
    result = run_ads_api(settings, client=_client(api))

    assert set(result.row_counts) >= {"ads_campaigns", "ads_campaign_daily_stats"}
    assert result.row_counts["ads_campaigns"] == 6

    campaigns = _rows(
        settings, "select campaign_id, channel, daily_budget_usd from landing.ads_campaigns"
    )
    assert len(campaigns) == 6
    assert all(row["channel"] for row in campaigns)


def test_pagination_lands_every_row_exactly_once(api: TestClient, settings: Settings) -> None:
    """Page size is 5 against 6 campaigns, so this only passes if paging works."""
    run_ads_api(settings, client=_client(api))

    ids = _rows(settings, "select distinct campaign_id from landing.ads_campaigns")
    total = api.get("/v1/campaigns", params={"limit": 250}, headers={"X-API-Key": API_KEY}).json()
    assert len(ids) == total["total"] == 6


def test_restated_days_land_as_extra_rows(api: TestClient, settings: Settings) -> None:
    """An append-only landing zone keeps every revision of a restated day."""
    run_ads_api(settings, client=_client(api))
    first = _rows(
        settings,
        "select count(*) as n, max(revision) as max_revision from landing.ads_campaign_daily_stats",
    )[0]
    assert first["max_revision"] == 1

    api.post("/v1/_admin/tick")
    run_ads_api(settings, client=_client(api))

    second = _rows(
        settings,
        "select count(*) as n, max(revision) as max_revision from landing.ads_campaign_daily_stats",
    )[0]
    assert second["max_revision"] > 1, "the restated rows must be visible"
    assert second["n"] > first["n"], "a restatement adds rows instead of overwriting"


def test_second_run_only_re_reads_the_cursor_boundary(api: TestClient, settings: Settings) -> None:
    """The `updated_since` cursor is kept in dlt state between runs.

    `updated_since` is inclusive, as such filters normally are, so the single
    campaign sitting exactly on the high-water mark is returned again. That is
    deliberate: an exclusive filter would silently drop rows that share a
    timestamp with the boundary. The landing zone is append-only and at-least-
    once by design, and the dbt layer takes the latest version per key.
    """
    first = run_ads_api(settings, client=_client(api))
    assert first.row_counts["ads_campaigns"] == 6

    second = run_ads_api(settings, client=_client(api))

    assert second.row_counts.get("ads_campaigns", 0) <= 1
    assert len(_rows(settings, "select campaign_id from landing.ads_campaigns")) <= 7


def test_changed_campaigns_are_picked_up_on_the_next_run(
    api: TestClient, settings: Settings
) -> None:
    run_ads_api(settings, client=_client(api))
    api.post("/v1/_admin/tick", params={"campaign_changes": 2})

    result = run_ads_api(settings, client=_client(api))

    assert result.row_counts.get("ads_campaigns", 0) >= 2
