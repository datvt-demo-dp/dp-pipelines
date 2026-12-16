"""Keeps the simulated application database changing.

Without this the platform has nothing to ingest after the initial backfill: the
CDC pipeline would run hourly and correctly find no changes, which demonstrates
nothing. Each run inserts signups, opens sessions, upgrades and cancels a few
plans, and -- roughly one time in three -- hard-deletes a user, which is the
case the SCD2 model's `is_deleted` branch exists for.

Separate from the ingestion DAGs on purpose. It writes to the source; they read
from it. A failure here means the simulation stopped, not that the pipeline is
broken, and conflating the two would send somebody to the wrong place.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from common.alerts import notify_failure
from common.config import get_config
from common.ecs import run_container

config = get_config()

with DAG(
    dag_id="seed_appdb",
    description="Generates activity in the simulated application database",
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    # A missed window is not worth catching up: the simulation only has to keep
    # producing change, not to produce a particular amount of it.
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["source", "simulation"],
) as dag:
    run_container(
        task_id="step",
        command=["run", "--iterations", "1", "--signups", "40"],
        task_definition=config.seeder_task_definition,
        container_name=config.seeder_container,
    )
