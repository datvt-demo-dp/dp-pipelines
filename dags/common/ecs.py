"""Factory for the ECS Fargate tasks every pipeline step runs as.

Each step is one container run, which is what makes this platform easy to
debug: the same image and the same command that Airflow runs can be run by hand
locally with `docker run`, and a failure is a container exit code plus a log
stream rather than something tangled up in the scheduler.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator

from common.config import PlatformConfig, get_config

#: Fargate pulls the image and starts the task; 10 minutes is generous enough
#: for a cold start and short enough to fail fast on a bad task definition.
START_TIMEOUT_SECONDS = 600


def run_container(
    task_id: str,
    command: list[str],
    *,
    task_definition: str | None = None,
    container_name: str | None = None,
    environment: dict[str, str] | None = None,
    cpu: str | None = None,
    memory: str | None = None,
    config: PlatformConfig | None = None,
    **operator_kwargs: Any,
) -> EcsRunTaskOperator:
    """Returns an operator that runs one container to completion on Fargate.

    `deferrable=True` matters for cost: a task that waits for a long dlt load
    releases its Airflow worker slot to the triggerer instead of occupying it,
    so the scheduler stays small.
    """
    config = config or get_config()
    overrides: dict[str, Any] = {
        "containerOverrides": [
            {
                "name": container_name or config.ingestion_container,
                "command": command,
                **(
                    {
                        "environment": [
                            {"name": key, "value": value} for key, value in environment.items()
                        ]
                    }
                    if environment
                    else {}
                ),
            }
        ]
    }
    if cpu:
        overrides["cpu"] = cpu
    if memory:
        overrides["memory"] = memory

    return EcsRunTaskOperator(
        task_id=task_id,
        aws_conn_id=config.aws_conn_id,
        region_name=config.aws_region,
        cluster=config.ecs_cluster,
        task_definition=task_definition or config.ingestion_task_definition,
        launch_type="FARGATE",
        overrides=overrides,
        network_configuration=config.network_configuration,
        # Stream the container's CloudWatch logs into the Airflow task log, so a
        # failure is diagnosable without leaving the UI.
        awslogs_group=config.log_group,
        awslogs_stream_prefix=f"ecs/{container_name or config.ingestion_container}",
        awslogs_fetch_interval=timedelta(seconds=10),
        wait_for_completion=True,
        deferrable=True,
        waiter_delay=10,
        waiter_max_attempts=360,
        number_logs_exception=50,
        **operator_kwargs,
    )


def run_ingestion(task_id: str, command: list[str], **kwargs: Any) -> EcsRunTaskOperator:
    """Runs a `dataplatform` CLI command in the ingestion image."""
    config = kwargs.pop("config", None) or get_config()
    return run_container(
        task_id,
        command,
        task_definition=config.ingestion_task_definition,
        container_name=config.ingestion_container,
        config=config,
        **kwargs,
    )


def run_dbt(task_id: str, command: list[str], **kwargs: Any) -> EcsRunTaskOperator:
    """Runs a dbt command in the dbt-runner image published by the dbt repo."""
    config = kwargs.pop("config", None) or get_config()
    return run_container(
        task_id,
        command,
        task_definition=config.dbt_task_definition,
        container_name=config.dbt_container,
        config=config,
        **kwargs,
    )
