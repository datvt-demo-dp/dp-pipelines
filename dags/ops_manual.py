"""Manually triggered operational DAGs.

These exist so the one-off jobs an environment needs are run the same way as
everything else -- same image, same logs, same alerting -- instead of from
somebody's laptop.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from common.alerts import notify_failure
from common.config import get_config
from common.ecs import run_dbt, run_ingestion

config = get_config()

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 0,
    "on_failure_callback": notify_failure,
}
COMMON = {
    "schedule": None,
    "start_date": pendulum.datetime(2026, 1, 1, tz="UTC"),
    "catchup": False,
    "max_active_runs": 1,
    "default_args": DEFAULT_ARGS,
}

with DAG(
    dag_id="ops_init_replication",
    description=(
        "Creates the publication and slot and lands the initial snapshot. "
        "Run once per environment, before the first scheduled CDC load: "
        "Postgres exports a snapshot only when the slot is created."
    ),
    tags=["ops", "cdc", config.environment],
    **COMMON,
) as init_replication:
    run_ingestion(
        task_id="init_replication",
        command=["dataplatform", "init-replication"],
    )

with DAG(
    dag_id="ops_reset_replication",
    description=(
        "Drops and recreates the slot, then reloads the initial snapshot. "
        "Destructive: the landing zone gains a second full copy of every table."
    ),
    tags=["ops", "cdc", "destructive", config.environment],
    **COMMON,
) as reset_replication:
    run_ingestion(
        task_id="reset_replication",
        command=["dataplatform", "ingest-app-db", "--reset"],
    )

with DAG(
    dag_id="ops_dbt_full_refresh",
    description="Rebuilds every incremental model from the landing zone.",
    tags=["ops", "dbt", config.environment],
    **COMMON,
) as dbt_full_refresh:
    run_dbt(
        task_id="dbt_full_refresh",
        command=["dbt", "build", "--target", config.environment, "--full-refresh"],
    )

with DAG(
    dag_id="ops_schema_evolution_demo",
    description=(
        "Adds a column to the source database, then runs CDC so the new column "
        "appears in the landing zone. Demonstrates schema evolution end to end."
    ),
    tags=["ops", "demo", config.environment],
    **COMMON,
) as schema_evolution_demo:
    add_column = run_ingestion(
        task_id="add_source_column",
        command=[
            "python",
            "-m",
            "dataplatform.seeder.cli",
            "add-column",
            "--table",
            "users",
            "--column",
            "marketing_opt_in",
            "--type",
            "text",
        ],
    )
    land_changes = run_ingestion(
        task_id="land_changes",
        command=["dataplatform", "ingest-app-db"],
    )
    add_column >> land_changes
