"""Builds the dlt destination (and optional S3 staging) from settings."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import dlt
from dlt.common.destination import Destination

from dataplatform.ingestion.settings import Settings


def build_destination(settings: Settings) -> Destination[Any, Any]:
    """Returns the dlt destination for the configured environment."""
    if settings.destination == "duckdb":
        path = Path(settings.duckdb_path).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        return dlt.destinations.duckdb(str(path))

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
    return dlt.destinations.snowflake(
        credentials=credentials,
        # None is dlt's default and means "build a temporary stage", which
        # needs credentials of its own. See Settings.snowflake_stage_name.
        stage_name=settings.snowflake_stage_name,
    )


def build_staging(settings: Settings) -> Destination[Any, Any] | None:
    """Returns the filesystem staging destination, when an S3 bucket is set.

    Staging through S3 means Snowflake loads with COPY from Parquet instead of
    row-wise inserts. The ECS task role grants the bucket access, so no keys
    are passed here.
    """
    if settings.destination != "snowflake" or not settings.staging_bucket:
        return None
    return dlt.destinations.filesystem(bucket_url=f"s3://{settings.staging_bucket}")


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
        staging=build_staging(settings),
        dataset_name=dataset_name or settings.dataset_name,
        progress="log",
    )
