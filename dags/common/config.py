"""Environment the DAGs run against, read from the Airflow task's environment.

Terraform injects these when it renders the Airflow task definition, so the
same DAG files run unchanged in nonprod and prod and nothing environment-
specific is committed.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache


def _list(name: str, default: str = "") -> list[str]:
    return [item.strip() for item in os.environ.get(name, default).split(",") if item.strip()]


@dataclass(frozen=True)
class PlatformConfig:
    """Everything a DAG needs to launch an ECS task."""

    environment: str = field(default_factory=lambda: os.environ.get("DP_ENVIRONMENT", "local"))
    aws_region: str = field(default_factory=lambda: os.environ.get("AWS_REGION", "ap-southeast-1"))
    aws_conn_id: str = field(
        default_factory=lambda: os.environ.get("DP_AWS_CONN_ID", "aws_default")
    )

    ecs_cluster: str = field(default_factory=lambda: os.environ.get("DP_ECS_CLUSTER", "local"))
    subnet_ids: list[str] = field(default_factory=lambda: _list("DP_SUBNET_IDS"))
    security_group_ids: list[str] = field(default_factory=lambda: _list("DP_SECURITY_GROUP_IDS"))
    assign_public_ip: str = field(
        default_factory=lambda: os.environ.get("DP_ASSIGN_PUBLIC_IP", "ENABLED")
    )

    #: Task-definition *families*. Airflow uses the family's latest ACTIVE
    #: revision, so a deploy from the pipelines or dbt repo takes effect without
    #: redeploying Airflow itself.
    ingestion_task_definition: str = field(
        default_factory=lambda: os.environ.get("DP_INGESTION_TASK_DEFINITION", "local-ingestion")
    )
    dbt_task_definition: str = field(
        default_factory=lambda: os.environ.get("DP_DBT_TASK_DEFINITION", "local-dbt-runner")
    )
    ingestion_container: str = field(
        default_factory=lambda: os.environ.get("DP_INGESTION_CONTAINER", "ingestion")
    )
    dbt_container: str = field(
        default_factory=lambda: os.environ.get("DP_DBT_CONTAINER", "dbt-runner")
    )
    #: The seeder writes to the *source* database, so it is a separate task
    #: definition with a separate entry point: nothing that reads the source can
    #: accidentally be asked to write to it.
    seeder_task_definition: str = field(
        default_factory=lambda: os.environ.get("DP_SEEDER_TASK_DEFINITION", "local-appdb-seeder")
    )
    seeder_container: str = field(
        default_factory=lambda: os.environ.get("DP_SEEDER_CONTAINER", "seeder")
    )

    log_group: str = field(
        default_factory=lambda: os.environ.get("DP_TASK_LOG_GROUP", "/aws/ecs/local")
    )
    discord_webhook_url: str | None = field(
        default_factory=lambda: os.environ.get("DP_DISCORD_WEBHOOK_URL") or None
    )

    @property
    def network_configuration(self) -> dict[str, object]:
        """awsvpc network configuration for a Fargate task."""
        return {
            "awsvpcConfiguration": {
                "subnets": self.subnet_ids,
                "securityGroups": self.security_group_ids,
                "assignPublicIp": self.assign_public_ip,
            }
        }

    @property
    def is_cloud(self) -> bool:
        """False in the local compose stack, where there is no ECS."""
        return self.environment in {"nonprod", "prod"}


@lru_cache
def get_config() -> PlatformConfig:
    """Process-wide platform configuration."""
    return PlatformConfig()
