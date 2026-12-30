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
    aws_region: str = field(default_factory=lambda: os.environ.get("AWS_REGION", "ap-southeast-2"))
    aws_conn_id: str = field(
        default_factory=lambda: os.environ.get("DP_AWS_CONN_ID", "aws_default")
    )

    ecs_cluster: str = field(default_factory=lambda: os.environ.get("DP_ECS_CLUSTER", "local"))
    subnet_ids: list[str] = field(default_factory=lambda: _list("DP_SUBNET_IDS"))
    security_group_ids: list[str] = field(default_factory=lambda: _list("DP_SECURITY_GROUP_IDS"))
    assign_public_ip: str = field(
        default_factory=lambda: os.environ.get("DP_ASSIGN_PUBLIC_IP", "ENABLED")
    )

    ingestion_container: str = field(
        default_factory=lambda: os.environ.get("DP_INGESTION_CONTAINER", "ingestion")
    )
    dbt_container: str = field(
        default_factory=lambda: os.environ.get("DP_DBT_CONTAINER", "dbt-runner")
    )
    log_group: str = field(
        default_factory=lambda: os.environ.get("DP_TASK_LOG_GROUP", "/aws/ecs/local")
    )
    discord_webhook_url: str | None = field(
        default_factory=lambda: os.environ.get("DP_DISCORD_WEBHOOK_URL") or None
    )

    # Task-definition *families*, named as Terraform names them. Airflow uses a
    # family's latest ACTIVE revision, so a deploy from the pipelines or dbt repo
    # takes effect without redeploying Airflow itself.

    def ingestion_task_definition(self, pipeline: str) -> str:
        """Family of one ingestion pipeline."""
        return f"{self.environment}-ingest-{pipeline}"

    @property
    def dbt_task_definition(self) -> str:
        """Family of the dbt runner."""
        return f"{self.environment}-dbt-runner"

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


@lru_cache
def get_config() -> PlatformConfig:
    """Process-wide platform configuration."""
    return PlatformConfig()
