"""Replicates the application database's changes into the landing zone.

Runs hourly. Each run reads the changes committed since the previous run and
stops, so a missed run is caught up by the next one without any backfill: the
replication slot holds the WAL until it is confirmed.

The *first* run against a fresh environment also creates the publication and the
slot and lands the initial snapshot, which is why there is no bootstrap DAG
beside this one. Postgres exports a consistent snapshot only at the moment it
creates the slot, so the run that creates it is the only run that can load what
existed beforehand.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from assets import APP_DB_LANDING
from common.alerts import notify_failure
from common.config import get_config
from common.ecs import run_ingestion

config = get_config()

with DAG(
    dag_id="ingest_app_db",
    description="CDC from the application Postgres into the append-only landing zone",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    # The replication slot is a single cursor on the server: two concurrent
    # readers would fight over it, so only one run may be active.
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["ingestion", "cdc", config.environment],
) as dag:
    run_ingestion(
        task_id="land_app_db_changes",
        pipeline="app-db",
        command=["dataplatform", "ingest-app-db"],
        outlets=[APP_DB_LANDING],
    )
