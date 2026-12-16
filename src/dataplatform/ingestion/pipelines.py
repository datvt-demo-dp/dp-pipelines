"""The two ingestion pipelines, as plain functions the CLI and tests both call."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from dataplatform.ingestion.destinations import make_pipeline
from dataplatform.ingestion.landing import landed_row_counts, load_append_only, summarise
from dataplatform.ingestion.settings import Settings
from dataplatform.ingestion.sources.ads_api import AdsApiClient, ads_api_source
from dataplatform.ingestion.sources.app_db_cdc import (
    change_stream,
    initialise_replication,
    make_credentials,
)

logger = logging.getLogger(__name__)

APP_DB_PIPELINE = "app_db_cdc"
ADS_API_PIPELINE = "ads_api"


@dataclass
class IngestionResult:
    """What a pipeline run produced, for logs, notifications and tests."""

    pipeline_name: str
    row_counts: dict[str, int]
    summary: str
    initial_snapshot: bool = False

    @property
    def total_rows(self) -> int:
        """Rows landed across every table."""
        return sum(self.row_counts.values())


def _require_dsn(settings: Settings) -> str:
    if settings.appdb_dsn is None:
        raise RuntimeError("DP_APPDB_DSN is not set; the CDC pipeline needs the source database.")
    return settings.appdb_dsn.get_secret_value()


def init_app_db_replication(
    settings: Settings, *, reset: bool = False
) -> IngestionResult | None:
    """Creates the publication and slot, and lands the initial snapshot.

    It loads the snapshot rather than only creating the slot, and that is not a
    convenience. Postgres exports a consistent snapshot **only at the moment it
    creates the slot**; an `init-replication` that threw it away would leave the
    landing zone permanently missing everything that existed beforehand, and the
    next `ingest-app-db` would quietly find nothing to do -- because the slot
    already exists, so no snapshot is offered, and the change stream starts from
    the slot's creation. The result is an empty landing zone and a green run,
    which is the worst combination available.

    Returns None when the slot already existed and nothing was done.
    """
    credentials = make_credentials(_require_dsn(settings))

    snapshots = initialise_replication(
        slot_name=settings.replication_slot,
        publication_name=settings.replication_publication,
        schema_name=settings.appdb_schema,
        table_names=settings.appdb_table_list,
        credentials=credentials,
        reset=reset,
    )
    if not snapshots:
        logger.info("Replication already initialised for slot %r.", settings.replication_slot)
        return None

    logger.info("Loading the initial snapshot of %s table(s).", len(snapshots))
    pipeline = make_pipeline(settings, APP_DB_PIPELINE)
    load_info = load_append_only(pipeline, snapshots)

    return IngestionResult(
        pipeline_name=APP_DB_PIPELINE,
        row_counts=landed_row_counts(pipeline),
        summary=summarise(load_info, settings.appdb_table_list),
        initial_snapshot=True,
    )


def run_app_db_cdc(settings: Settings, *, reset: bool = False) -> IngestionResult:
    """Lands the application database's changes in the append-only landing zone.

    On the very first run (or after ``reset``) this also loads the initial
    snapshot that Postgres exports when it creates the replication slot, so the
    landing zone starts from a complete picture with no gap before the first
    change.
    """
    credentials = make_credentials(_require_dsn(settings))
    pipeline = make_pipeline(settings, APP_DB_PIPELINE)

    snapshots = initialise_replication(
        slot_name=settings.replication_slot,
        publication_name=settings.replication_publication,
        schema_name=settings.appdb_schema,
        table_names=settings.appdb_table_list,
        credentials=credentials,
        reset=reset,
    )
    row_counts: dict[str, int] = {}
    if snapshots:
        logger.info("Loading the initial snapshot of %s table(s).", len(snapshots))
        load_append_only(pipeline, snapshots)
        row_counts |= landed_row_counts(pipeline)

    changes = change_stream(
        slot_name=settings.replication_slot,
        publication_name=settings.replication_publication,
        credentials=credentials,
    )
    load_info = load_append_only(pipeline, changes)
    for table, count in landed_row_counts(pipeline).items():
        row_counts[table] = row_counts.get(table, 0) + count

    return IngestionResult(
        pipeline_name=APP_DB_PIPELINE,
        row_counts=row_counts,
        summary=summarise(load_info, settings.appdb_table_list),
        initial_snapshot=bool(snapshots),
    )


def run_ads_api(settings: Settings, *, client: AdsApiClient | None = None) -> IngestionResult:
    """Lands advertising campaigns and daily performance in the landing zone."""
    pipeline = make_pipeline(settings, ADS_API_PIPELINE)
    source: Any = ads_api_source(
        base_url=settings.ads_api_base_url,
        api_key=settings.ads_api_key.get_secret_value() if settings.ads_api_key else None,
        page_size=settings.ads_api_page_size,
        client=client,
    )
    load_info = load_append_only(pipeline, source)
    return IngestionResult(
        pipeline_name=ADS_API_PIPELINE,
        row_counts=landed_row_counts(pipeline),
        summary=summarise(load_info),
    )
