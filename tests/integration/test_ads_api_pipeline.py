"""End-to-end advertising ingestion: stand-in API -> dlt rest_api -> landing zone.

Needs nothing external -- the API is served on a local socket and the landing
zone is DuckDB -- so this runs in every test job.

The mock API's own behaviour is no longer tested here. It lives in
`vuthanhdatt/data-platform-simulators` and is tested there; what matters on this
side is that the source lands what it is given, and keeps landing it when the
upstream changes its mind about a day it already reported.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest

from dataplatform.ingestion.destinations import make_pipeline
from dataplatform.ingestion.pipelines import run_ads_api
from dataplatform.ingestion.settings import Settings
from tests.support.fake_ads_api import API_KEY, FakeAdsApi, campaign, serving, stat

STAT_DAYS = 10


@pytest.fixture
def api() -> FakeAdsApi:
    """Six campaigns and ten days of stats for one of them."""
    return FakeAdsApi(
        campaigns=[campaign(f"cmp_{i}", f"2026-02-{i + 1:02d}T09:00:00+00:00") for i in range(6)],
        stats=[stat("cmp_0", f"2026-03-{day:02d}") for day in range(1, STAT_DAYS + 1)],
    )


@pytest.fixture
def base_url(api: FakeAdsApi) -> Iterator[str]:
    with serving(api) as url:
        yield url


@pytest.fixture
def settings(tmp_path: Path, base_url: str) -> Settings:
    return Settings(
        environment="local",
        destination="duckdb",
        duckdb_path=str(tmp_path / "warehouse.duckdb"),
        landing_schema="landing",
        ads_api_base_url=base_url,
        ads_api_key=API_KEY,
        ads_api_page_size=5,
        ads_api_lookback_days=4,
    )


def _rows(settings: Settings, sql: str) -> list[dict[str, Any]]:
    with duckdb.connect(settings.duckdb_path, read_only=True) as connection:
        relation = connection.sql(sql)
        return [dict(zip(relation.columns, row, strict=True)) for row in relation.fetchall()]


def test_campaigns_and_stats_both_land(settings: Settings) -> None:
    result = run_ads_api(settings)

    assert set(result.row_counts) >= {"ads_campaigns", "ads_campaign_daily_stats"}
    assert result.row_counts["ads_campaigns"] == 6

    campaigns = _rows(
        settings, "select campaign_id, channel, daily_budget_usd from landing.ads_campaigns"
    )
    assert len(campaigns) == 6
    assert all(row["channel"] for row in campaigns)


def test_pagination_lands_every_row_exactly_once(settings: Settings, api: FakeAdsApi) -> None:
    """Page size is 5 against 6 campaigns, so this only passes if paging works."""
    run_ads_api(settings)

    ids = _rows(settings, "select distinct campaign_id from landing.ads_campaigns")
    assert len(ids) == len(api.campaigns) == 6
    assert len(api.params_for("/v1/campaigns")) == 2, "one page is not a pagination test"


def test_the_landing_zone_is_append_only(settings: Settings) -> None:
    """Every table dlt creates here must be `append`, whatever the source hints.

    The SCD2 history downstream is derived from this log. A merge would collapse
    it and there would be nothing to derive.
    """
    run_ads_api(settings)

    schema = make_pipeline(settings, "ads_api").default_schema
    for name, table in schema.tables.items():
        if name.startswith("_dlt"):
            continue
        assert table.get("write_disposition") == "append", name


def test_restated_days_land_as_extra_rows(settings: Settings, api: FakeAdsApi) -> None:
    """An append-only landing zone keeps every revision of a restated day.

    This is the test that `primary_key: []` and `lag` exist for. Remove either
    and the restatement is dropped: without `lag` it is never requested, and
    without the empty primary key dlt de-duplicates it away on arrival.
    """
    run_ads_api(settings)
    first = _rows(
        settings,
        "select count(*) as n, max(revision) as max_revision from landing.ads_campaign_daily_stats",
    )[0]
    assert first["n"] == STAT_DAYS
    assert first["max_revision"] == 1

    # The upstream revises the last three days, as ad platforms do.
    restated = {f"2026-03-{day:02d}" for day in (STAT_DAYS - 2, STAT_DAYS - 1, STAT_DAYS)}
    api.stats = [
        stat(row["campaign_id"], row["stat_date"], revision=2, spend=row["spend_usd"] * 1.5)
        if row["stat_date"] in restated
        else row
        for row in api.stats
    ]

    run_ads_api(settings)

    second = _rows(
        settings,
        "select count(*) as n, max(revision) as max_revision from landing.ads_campaign_daily_stats",
    )[0]
    assert second["max_revision"] == 2, "the restated rows must be visible"
    assert second["n"] > first["n"], "a restatement adds rows instead of overwriting"

    # Both versions of a restated day survive; the dbt layer picks the latest.
    versions = _rows(
        settings,
        "select revision, count(*) as n from landing.ads_campaign_daily_stats"
        " where stat_date = '2026-03-10' group by revision order by revision",
    )
    assert [row["revision"] for row in versions] == [1, 2]


def test_a_second_run_asks_only_for_the_window_it_has_to(
    settings: Settings, api: FakeAdsApi
) -> None:
    """Incremental, not a full re-read: the cursor is kept in dlt state."""
    run_ads_api(settings)
    api.reset_requests()

    run_ads_api(settings)

    asked = api.params_for("/v1/insights")
    assert asked, "the second run asked for nothing at all"
    # Ten days of history, a four-day window: the floor moved forward.
    assert asked[0]["start_date"] == ["2026-03-06"], asked[0]

    campaigns = api.params_for("/v1/campaigns")
    assert campaigns[0]["updated_since"] == ["2026-02-06T09:00:00+00:00"], campaigns[0]


def test_changed_campaigns_are_picked_up_on_the_next_run(
    settings: Settings, api: FakeAdsApi
) -> None:
    run_ads_api(settings)

    api.campaigns.append(campaign("cmp_new", "2026-04-01T00:00:00+00:00"))
    result = run_ads_api(settings)

    assert result.row_counts.get("ads_campaigns", 0) >= 1
    ids = {
        row["campaign_id"]
        for row in _rows(settings, "select campaign_id from landing.ads_campaigns")
    }
    assert "cmp_new" in ids
