"""The one manually triggered DAG.

It exists so the job an environment occasionally needs is run the same way as
everything else -- same image, same logs, same alerting -- instead of from
somebody's laptop.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from common.alerts import notify_failure
from common.config import get_config
from common.ecs import run_dbt

config = get_config()

with DAG(
    dag_id="ops_dbt_full_refresh",
    description="Rebuilds every incremental model from the landing zone.",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 0,
        "on_failure_callback": notify_failure,
    },
    tags=["ops", "dbt", config.environment],
) as dag:
    run_dbt(
        task_id="dbt_full_refresh",
        command=["dbt", "build", "--target", config.environment, "--full-refresh"],
    )
