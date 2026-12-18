"""Command-line entry point for every containerised ingestion task.

One image, one entry point: Airflow's `EcsRunTaskOperator` only has to override
the container command, so adding a pipeline never means a new task definition
or a new image.
"""

from __future__ import annotations

import logging
import sys
import traceback
from collections.abc import Callable
from typing import Annotated

import typer

from dataplatform.ingestion.pipelines import IngestionResult, run_ads_api, run_app_db_cdc
from dataplatform.ingestion.settings import Settings, get_settings
from dataplatform.notify import DiscordNotifier

app = typer.Typer(
    name="dataplatform",
    help="Ingestion tasks for the AWS + Snowflake data platform.",
    no_args_is_help=True,
    add_completion=False,
)

logger = logging.getLogger(__name__)


def _configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
        stream=sys.stdout,
        force=True,
    )


def _notifier(settings: Settings) -> DiscordNotifier:
    return DiscordNotifier(
        webhook_url=settings.discord_webhook_url.get_secret_value()
        if settings.discord_webhook_url
        else None,
        environment=settings.environment,
    )


def _notify_safely(send: Callable[[], object]) -> None:
    """Runs a notification and swallows its failure.

    A notifier that raises inside the error path replaces the real exception in
    the task's log with "Could not post to Discord", which hides the cause of
    the failure it was reporting. Alerting is best-effort; the pipeline's own
    result is not.
    """
    try:
        send()
    except Exception:
        logger.warning("Could not send the notification", exc_info=True)


def _report(settings: Settings, result: IngestionResult) -> None:
    tables = ", ".join(f"{name}={count}" for name, count in sorted(result.row_counts.items()))
    logger.info("%s finished: %s | %s", result.pipeline_name, result.summary, tables or "no rows")
    if settings.notify_on_success:
        _notify_safely(
            lambda: _notifier(settings).success(
                f"Ingestion succeeded: {result.pipeline_name}",
                result.summary,
                rows=str(result.total_rows),
                tables=tables or "none",
            )
        )


def _run(settings: Settings, label: str, func: object, **kwargs: object) -> None:
    """Runs one pipeline, reporting failures to Discord before exiting non-zero."""
    try:
        result = func(settings, **kwargs)  # type: ignore[operator]
    except Exception as exc:
        logger.exception("%s failed", label)
        description = f"```\n{traceback.format_exc()[-1500:]}\n```"
        error_name = type(exc).__name__
        _notify_safely(
            lambda: _notifier(settings).failure(
                f"Ingestion failed: {label}",
                description,
                error=error_name,
                destination=settings.destination,
            )
        )
        raise typer.Exit(code=1) from exc
    _report(settings, result)


Verbose = Annotated[bool, typer.Option("--verbose", "-v", help="Log at DEBUG level.")]


@app.command("ingest-app-db")
def ingest_app_db(
    reset: Annotated[
        bool,
        typer.Option("--reset", help="Recreate the slot and reload the initial snapshot."),
    ] = False,
    verbose: Verbose = False,
) -> None:
    """Lands application-database changes (CDC) in the append-only landing zone.

    The first run against a fresh database also creates the publication and slot
    and loads the initial snapshot; there is no separate bootstrap command.
    `--reset` does that again from scratch, which is useful locally and
    destructive anywhere else: the landing zone gains a second full copy of
    every table.
    """
    _configure_logging(verbose)
    _run(get_settings(), "app_db_cdc", run_app_db_cdc, reset=reset)


@app.command("ingest-ads")
def ingest_ads(verbose: Verbose = False) -> None:
    """Lands advertising campaigns and daily performance in the landing zone."""
    _configure_logging(verbose)
    _run(get_settings(), "ads_api", run_ads_api)


@app.command("notify")
def notify_command(
    title: Annotated[str, typer.Argument(help="Notification title.")],
    description: Annotated[str, typer.Option("--description", "-d")] = "",
    level: Annotated[
        str, typer.Option("--level", "-l", help="failure|success|warning")
    ] = "failure",
    verbose: Verbose = False,
) -> None:
    """Posts a message to Discord. Used by CI and by Airflow callbacks."""
    _configure_logging(verbose)
    settings = get_settings()
    notifier = _notifier(settings)
    send = {"failure": notifier.failure, "success": notifier.success, "warning": notifier.warning}
    if level not in send:
        raise typer.BadParameter(f"level must be one of {', '.join(send)}")
    sent = send[level](title, description)
    typer.echo("Sent." if sent else "Discord is not configured; nothing sent.")


@app.command("check-config")
def check_config(verbose: Verbose = False) -> None:
    """Prints the resolved configuration, with secrets masked. Handy in a new environment."""
    _configure_logging(verbose)
    settings = get_settings()
    for field_name in sorted(type(settings).model_fields):
        value = getattr(settings, field_name)
        shown = "***set***" if value is not None and hasattr(value, "get_secret_value") else value
        typer.echo(f"{field_name:38} = {shown}")
    typer.echo(f"{'appdb_table_list':38} = {settings.appdb_table_list}")


if __name__ == "__main__":  # pragma: no cover
    app()
