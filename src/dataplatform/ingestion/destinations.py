"""Builds the dlt destination from settings."""

from __future__ import annotations

import os
from typing import Any

import dlt
from dlt.common.destination import Destination

from dataplatform.ingestion.settings import Settings


def build_destination(settings: Settings) -> Destination[Any, Any]:
    """Returns the dlt Snowflake destination."""
    missing = [
        name
        for name in (
            "snowflake_account",
            "snowflake_user",
            "snowflake_database",
            "snowflake_warehouse",
            "snowflake_private_key",
        )
        if getattr(settings, name) is None
    ]
    if missing:
        raise RuntimeError(
            "Snowflake destination is missing required settings: "
            + ", ".join(f"DP_{name.upper()}" for name in missing)
        )

    credentials: dict[str, Any] = {
        # dlt names the account identifier `host`. It does not read `account`, so
        # passing that left the account unset and the load failed with
        # "Missing ... `host`" after a whole successful extract.
        "host": settings.snowflake_account,
        "username": settings.snowflake_user,
        "database": settings.snowflake_database,
        "warehouse": settings.snowflake_warehouse,
        "private_key": settings.snowflake_private_key.get_secret_value(),  # type: ignore[union-attr]
    }
    if settings.snowflake_role:
        credentials["role"] = settings.snowflake_role
    if settings.snowflake_private_key_passphrase:
        credentials["private_key_passphrase"] = (
            settings.snowflake_private_key_passphrase.get_secret_value()
        )
    return dlt.destinations.snowflake(credentials=credentials)


def make_pipeline(
    settings: Settings,
    pipeline_name: str,
    dataset_name: str | None = None,
) -> dlt.Pipeline:
    """Creates a dlt pipeline wired to the configured destination."""
    # Keep dlt's working directory inside the container's writable layer so a
    # Fargate task with a read-only root filesystem still runs.
    os.environ.setdefault("DLT_DATA_DIR", "/tmp/dlt")

    # dlt reports anonymous usage to an external endpoint by default. Whatever
    # it does or does not contain, a pipeline that runs against a private
    # application database should not be posting to a third party on every run
    # without anyone having decided that it should. `setdefault`, so anybody who
    # does decide otherwise can set it back.
    os.environ.setdefault("RUNTIME__DLTHUB_TELEMETRY", "false")
    return dlt.pipeline(
        pipeline_name=pipeline_name,
        destination=build_destination(settings),
        dataset_name=dataset_name or settings.dataset_name,
        progress="log",
    )
