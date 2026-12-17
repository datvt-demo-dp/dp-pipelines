"""What the ads source asks the API for, and what it does with the answers.

Everything here is asserted on the HTTP traffic, because that is where the two
non-obvious configuration choices in `sources/ads_api.py` are visible:
`primary_key: []` (keep every restatement) and `lag` (go back and look for
them). A test that only counted rows would pass with either of them removed.
"""

from __future__ import annotations

from typing import Any

import dlt

from dataplatform.ingestion.sources.ads_api import ads_api_source
from tests.support.fake_ads_api import API_KEY, FakeAdsApi, campaign, serving, stat


def _collect(source: Any, resource: str) -> list[dict[str, Any]]:
    """Extracts one resource without needing a destination."""
    return list(source.resources[resource])


def test_the_cursor_is_followed_to_the_last_page() -> None:
    state = FakeAdsApi(
        campaigns=[campaign(f"cmp_{i}", f"2026-01-{i + 1:02d}T00:00:00+00:00") for i in range(7)]
    )
    with serving(state) as base_url:
        rows = _collect(ads_api_source(base_url, API_KEY, page_size=3), "ads_campaigns")

    assert [r["campaign_id"] for r in rows] == [f"cmp_{i}" for i in range(7)]
    asked = state.params_for("/v1/campaigns")
    assert len(asked) == 3, asked
    assert all(p["limit"] == ["3"] for p in asked)
    assert "cursor" not in asked[0]
    assert [p["cursor"] for p in asked[1:]] == [["3"], ["6"]]


def test_the_api_key_is_sent_as_a_header() -> None:
    """Without it every request is a 401 and the run lands nothing."""
    state = FakeAdsApi(campaigns=[campaign("cmp_0", "2026-01-01T00:00:00+00:00")])
    with serving(state) as base_url:
        rows = _collect(ads_api_source(base_url, API_KEY), "ads_campaigns")
    assert len(rows) == 1


def test_rate_limiting_is_retried() -> None:
    """dlt's REST client retries 429 and honours Retry-After; prove it is on.

    The real API injects 429s deliberately. This is the behaviour that made a
    hand-written client look necessary, and the reason it is not.
    """
    state = FakeAdsApi(
        campaigns=[campaign("cmp_0", "2026-01-01T00:00:00+00:00")],
        rate_limit_first=3,
    )
    with serving(state) as base_url:
        rows = _collect(ads_api_source(base_url, API_KEY), "ads_campaigns")

    assert [r["campaign_id"] for r in rows] == ["cmp_0"]
    assert state.rate_limited == 3


def test_an_empty_api_is_not_an_error() -> None:
    with serving(FakeAdsApi()) as base_url:
        assert _collect(ads_api_source(base_url, API_KEY), "ads_campaigns") == []


def test_the_second_run_re_reads_the_restatement_window() -> None:
    """`lag` is the whole reason restatements are ever seen again.

    Run one stores a cursor at the newest `stat_date`. Without `lag`, run two
    would ask for everything strictly after it, and a correction to a day
    already loaded would never be requested -- let alone landed.
    """
    state = FakeAdsApi(
        stats=[stat("cmp_0", f"2026-03-{day:02d}") for day in range(1, 11)],
    )
    lookback = 4

    with serving(state) as base_url:
        pipeline = dlt.pipeline(
            pipeline_name="ads_lag_probe",
            destination="duckdb",
            dataset_name="landing",
            dev_mode=True,
        )
        pipeline.extract(
            ads_api_source(base_url, API_KEY, lookback_days=lookback).with_resources(
                "ads_campaign_daily_stats"
            )
        )
        first_run = state.params_for("/v1/insights")
        state.reset_requests()

        pipeline.extract(
            ads_api_source(base_url, API_KEY, lookback_days=lookback).with_resources(
                "ads_campaign_daily_stats"
            )
        )
        second_run = state.params_for("/v1/insights")

    assert first_run and second_run
    # Run one starts at the configured floor; run two starts `lookback` days
    # before the newest day it saw, not after it.
    assert first_run[0]["start_date"] == ["2024-01-01"]
    assert second_run[0]["start_date"] == ["2026-03-06"], second_run[0]
