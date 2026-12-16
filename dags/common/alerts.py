"""Failure notifications for every DAG in this repository."""

from __future__ import annotations

import logging
from typing import Any

from common.config import get_config

logger = logging.getLogger(__name__)


def notify_failure(context: dict[str, Any]) -> None:
    """Airflow `on_failure_callback`: posts the failed task to Discord.

    Never raises. A notifier that throws inside a failure callback would mask
    the original error and leave the task's real cause hidden.
    """
    try:
        from dataplatform.notify import DiscordNotifier

        config = get_config()
        task_instance = context.get("task_instance")
        dag_run = context.get("dag_run")
        exception = context.get("exception")

        dag_id = getattr(
            dag_run, "dag_id", context.get("dag").dag_id if context.get("dag") else "?"
        )
        task_id = getattr(task_instance, "task_id", "?")
        logical_date = getattr(dag_run, "logical_date", None)

        DiscordNotifier(
            webhook_url=config.discord_webhook_url,
            environment=config.environment,
        ).failure(
            f"Airflow task failed: {dag_id}.{task_id}",
            f"```\n{str(exception)[:1200]}\n```" if exception else "No exception was recorded.",
            dag=str(dag_id),
            task=str(task_id),
            run=str(getattr(dag_run, "run_id", "?")),
            logical_date=str(logical_date) if logical_date else "-",
            tries=str(getattr(task_instance, "try_number", "?")),
        )
    except Exception:
        logger.exception("Could not post the failure notification to Discord")


def notify_sla_miss(*args: Any, **kwargs: Any) -> None:
    """Airflow SLA-miss callback: warns in Discord that a DAG ran late."""
    try:
        from dataplatform.notify import DiscordNotifier

        config = get_config()
        DiscordNotifier(
            webhook_url=config.discord_webhook_url, environment=config.environment
        ).warning("Airflow SLA missed", f"args={args!r} kwargs={sorted(kwargs)}")
    except Exception:
        logger.exception("Could not post the SLA notification to Discord")
