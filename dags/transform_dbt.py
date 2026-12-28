"""Builds the Snowflake models once the application's changes have landed.

`dbt build` runs models, snapshots, tests and unit tests in dependency order,
so a test failure stops anything downstream of it from being published. The
snapshots run first and on their own: a snapshot can only see the state at the
moment it runs, so it must not wait behind a long model build.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from assets import APP_DB_LANDING, MARTS
from common.alerts import notify_failure
from common.config import get_config
from common.ecs import run_dbt

config = get_config()

with DAG(
    dag_id="transform_dbt",
    description="dbt build: landing -> SCD2 history -> staging -> marts",
    # Not on the ads landing zone too: with two assets Airflow waits for both, and
    # `ingest_ads_api` is paused. Whatever ads data has landed is still built.
    schedule=[APP_DB_LANDING],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "analytics-engineering",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["transform", "dbt", config.environment],
) as dag:
    snapshot = run_dbt(
        task_id="dbt_snapshot",
        command=["dbt", "snapshot", "--target", config.environment],
    )
    build = run_dbt(
        task_id="dbt_build",
        command=[
            "dbt",
            "build",
            "--target",
            config.environment,
            "--exclude",
            "resource_type:snapshot",
        ],
        outlets=[MARTS],
    )
    freshness = run_dbt(
        task_id="dbt_source_freshness",
        command=["dbt", "source", "freshness", "--target", config.environment],
        # Stale sources are worth knowing about but must not fail the build;
        # the ingestion DAGs own that alert.
        trigger_rule="all_done",
    )

    snapshot >> build >> freshness
