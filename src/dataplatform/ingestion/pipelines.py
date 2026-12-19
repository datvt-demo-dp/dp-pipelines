"""The two ingestion pipelines, as plain functions the CLI and tests both call."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import requests

from dataplatform.ingestion.destinations import make_pipeline
from dataplatform.ingestion.landing import landed_row_counts, load_append_only, summarise
from dataplatform.ingestion.settings import Settings
from dataplatform.ingestion.sources.ads_api import ads_api_source
from dataplatform.ingestion.sources.app_db_cdc import (
    change_stream,
    initialise_replication,
    make_credentials,
    replication_is_initialised,
    snapshot_state_marker,
    snapshotted_tables,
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
    #: Tables whose current rows this run loaded: all of them on a first run or
    #: reset, only the newly configured ones otherwise.
    backfilled_tables: tuple[str, ...] = ()

    @property
    def total_rows(self) -> int:
        """Rows landed across every table."""
        return sum(self.row_counts.values())


def _require_dsn(settings: Settings) -> str:
    if settings.appdb_dsn is None:
        raise RuntimeError("DP_APPDB_DSN is not set; the CDC pipeline needs the source database.")
    return settings.appdb_dsn.get_secret_value()


def run_app_db_cdc(settings: Settings, *, reset: bool = False) -> IngestionResult:
    """Lands the application database's changes in the append-only landing zone.

    **This is also the whole of the CDC setup.** On the very first run it
    creates the publication and slot and loads the initial snapshot, and the
    snapshot has to be loaded here or not at all: Postgres exports a consistent
    snapshot *only at the moment it creates the slot*. There is no separate
    bootstrap step to run, forget, or document -- a scheduled run against a
    fresh environment does the right thing by itself.

    **Adding a table** needs nothing more than adding its name to the
    configuration: the run notices it has not been snapshotted, publishes it,
    and backfills just that table before the change stream continues.

    ``reset`` is a true rebuild: it recreates the slot and replaces every CDC
    landing table with a fresh snapshot. The incremental dbt models do not
    retract keys that vanished before the rebuild, so run ``ops_dbt_full_refresh``
    afterwards.

    Getting this wrong is quiet rather than loud, which is why it is worth
    saying twice. If the slot existed but its snapshot had been discarded, the
    landing zone would be permanently missing everything that existed
    beforehand, and every run after that would succeed with nothing to do.
    """
    credentials = make_credentials(_require_dsn(settings))
    pipeline = make_pipeline(settings, APP_DB_PIPELINE)
    # Decide from the destination's state, not from an empty working directory.
    pipeline.sync_destination()

    if reset:
        # Write the intent down *before* destroying anything. It is committed
        # on its own, so a run that dies at any later point leaves "nothing is
        # snapshotted" behind and the next run backfills every table.
        logger.warning("Reset: clearing the record of snapshotted tables.")
        load_append_only(pipeline, snapshot_state_marker((), replace=True))

    slot_exists = replication_is_initialised(settings.replication_slot, credentials)
    known = snapshotted_tables(pipeline, slot_exists=slot_exists)
    setup = initialise_replication(
        slot_name=settings.replication_slot,
        publication_name=settings.replication_publication,
        schema_name=settings.appdb_schema,
        table_names=settings.appdb_table_list,
        credentials=credentials,
        snapshotted=known,
        reset=reset,
        open_transaction_wait_seconds=settings.backfill_open_transaction_wait_seconds,
    )
    row_counts: dict[str, int] = {}
    if setup.snapshots:
        logger.info("Loading the current rows of %s table(s).", len(setup.tables))
        if reset:
            for snapshot in setup.snapshots:
                snapshot.apply_hints(write_disposition="replace")
        load_append_only(
            pipeline,
            # The record is extracted with the rows, so it commits with them. It
            # carries the tables already known too: in an environment loaded
            # before this was recorded they are inferred, not stored, and
            # writing down only the new ones would make the old ones look new.
            [
                *setup.snapshots,
                snapshot_state_marker({*setup.tables, *(set() if reset else known)}),
            ],
            write_disposition="replace" if reset else "append",
            keep_disposition=setup.tables if reset else (),
        )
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
        initial_snapshot=setup.slot_created and bool(setup.snapshots),
        backfilled_tables=setup.tables if setup.snapshots else (),
    )


def run_ads_api(settings: Settings, *, session: requests.Session | None = None) -> IngestionResult:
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
