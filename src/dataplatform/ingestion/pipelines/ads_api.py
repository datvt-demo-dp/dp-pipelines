"""The advertising API pipeline."""

from __future__ import annotations

from typing import Any

import requests
from pydantic import Field, SecretStr

from dataplatform.ingestion.destinations import make_pipeline
from dataplatform.ingestion.landing import landed_row_counts, load_append_only, summarise
from dataplatform.ingestion.pipelines.result import IngestionResult
from dataplatform.ingestion.settings import Settings
from dataplatform.ingestion.sources.ads_api import ads_api_source

ADS_API_PIPELINE = "ads_api"


class AdsApiSettings(Settings):
    """What only this pipeline needs."""

    ads_api_base_url: str
    ads_api_key: SecretStr | None = None
    ads_api_page_size: int = Field(default=100, ge=1, le=1000)
    # Days of already-ingested history the daily-stats resource re-reads on
    # every run. Ad platforms restate spend and conversions for several days
    # after the fact, and the landing zone keeps every version, so this is the
    # window in which a correction can still be caught. Zero would mean trusting
    # the first number the API ever gave for a day.
    ads_api_lookback_days: int = Field(default=7, ge=0, le=90)


def run_ads_api(
    settings: AdsApiSettings, *, session: requests.Session | None = None
) -> IngestionResult:
    """Lands advertising campaigns and daily performance in the landing zone.

    `session` is for the tests, which point the source at a local socket.
    """
    pipeline = make_pipeline(settings, ADS_API_PIPELINE)
    source: Any = ads_api_source(
        base_url=settings.ads_api_base_url,
        api_key=settings.ads_api_key.get_secret_value() if settings.ads_api_key else None,
        page_size=settings.ads_api_page_size,
        lookback_days=settings.ads_api_lookback_days,
        session=session,
    )
    load_info = load_append_only(pipeline, source)
    return IngestionResult(
        pipeline_name=ADS_API_PIPELINE,
        row_counts=landed_row_counts(pipeline),
        summary=summarise(load_info),
    )
