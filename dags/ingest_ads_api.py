"""Loads advertising campaigns and daily performance into the landing zone.

Runs every six hours. The API restates recent days, so each run re-reads a
lookback window; the landing zone is append-only, so a restatement arrives as
an extra row with a higher revision rather than overwriting what came before.

Paused until somebody turns it on: the environments hold a prepared ads dataset
and have no advertising API to call.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG
from assets import ADS_API_LANDING
from common.alerts import notify_failure
from common.config import get_config
from common.ecs import run_ingestion

config = get_config()

with DAG(
    dag_id="ingest_ads_api",
    description="Advertising campaign metadata and daily insights",
    schedule="0 */6 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "data-platform",
        "retries": 3,
        "retry_delay": pendulum.duration(minutes=10),
        "on_failure_callback": notify_failure,
    },
    tags=["ingestion", "api", config.environment],
) as dag:
    run_ingestion(
        task_id="land_ads_api",
        pipeline="ads",
        command=["dataplatform", "ingest-ads"],
        outlets=[ADS_API_LANDING],
    )
