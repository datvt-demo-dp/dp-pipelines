"""Change data capture from the application Postgres database.

Wraps the `pg_replication` verified source, which is installed from
`vuthanhdatt/dlt-source-pg-replication` rather than copied in here -- dlt ships
verified sources by copying them into your project, and three thousand lines of
somebody else's code in front of this file is not what the repository is about.

Postgres logical replication (the built-in `pgoutput` plugin) is the mechanism,
so inserts, updates *and* hard deletes all reach the landing zone -- a timestamp
cursor would silently miss deletes and any change that is overwritten between
runs.

Every run reads the changes committed since the previous run and stops, so the
Airflow task is an ordinary scheduled batch rather than a long-lived process.
Progress is the slot's confirmed LSN plus dlt's own pipeline state.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from typing import Any

from dlt.common.schema.typing import TColumnSchema
from dlt.extract.resource import DltResource
from dlt.sources.credentials import ConnectionStringCredentials
from pg_replication import (
    init_replication,
    replication_resource,
    replication_slot_exists,
)

logger = logging.getLogger(__name__)


#: dlt configuration section the vendored source resolves its credentials from.
CREDENTIALS_ENV_VAR = "SOURCES__PG_REPLICATION__CREDENTIALS"

#: Replication metadata the change stream attaches to every row.
LSN_COLUMN = "_dlt_lsn"
DELETED_AT_COLUMN = "_dlt_deleted_ts"

#: Applied to the initial-snapshot resources as well as the change stream.
#:
#: The change stream adds these two columns itself, but the initial snapshot
#: does not -- it is an ordinary table read. Without them a freshly initialised
#: environment whose first run has no changes yet produces a landing table with
#: no `_dlt_lsn` at all, and every downstream model that orders by it breaks
#: until the first change happens to arrive. Declaring them up front makes the
#: landing schema the same from the very first load.
REPLICATION_METADATA_COLUMNS: dict[str, TColumnSchema] = {
    LSN_COLUMN: {"name": LSN_COLUMN, "data_type": "bigint", "nullable": True},
    DELETED_AT_COLUMN: {"name": DELETED_AT_COLUMN, "data_type": "timestamp", "nullable": True},
}


def make_credentials(dsn: str) -> ConnectionStringCredentials:
    """Builds dlt credentials from a plain Postgres DSN.

    The DSN must use the bare ``postgresql://`` scheme. The source opens its own
    psycopg2 replication connection from this string, and psycopg2 rejects a
    SQLAlchemy-style ``postgresql+driver://`` URL. SQLAlchemy must therefore
    also resolve ``postgresql://`` to psycopg2, which is why this project pins
    SQLAlchemy to 2.0: 2.1 made psycopg v3 the default for that URL, and the
    source's type adapters reject a psycopg v3 connection.

    Also exports the dlt configuration key the vendored source reads. Some of
    its helpers (``get_pg_version``) declare ``credentials`` as an injected
    config field and dlt resolves it even on the code path that already has an
    open cursor, so an explicitly passed credentials object is not enough on
    its own.
    """
    scheme = dsn.split("://", 1)[0]
    if "+" in scheme:
        raise ValueError(
            "The application database DSN must use the bare 'postgresql://' scheme; "
            f"got {scheme!r}."
        )
    credentials = ConnectionStringCredentials(dsn)
    credentials.resolve()
    os.environ[CREDENTIALS_ENV_VAR] = dsn
    return credentials


def replication_is_initialised(slot_name: str, credentials: ConnectionStringCredentials) -> bool:
    """True when the replication slot already exists on the server."""
    return bool(replication_slot_exists(slot_name=slot_name, credentials=credentials))


def initialise_replication(
    *,
    slot_name: str,
    publication_name: str,
    schema_name: str,
    table_names: Sequence[str],
    credentials: ConnectionStringCredentials,
    reset: bool = False,
) -> list[DltResource]:
    """Creates the publication and slot, and returns initial-snapshot resources.

    Postgres only exports a consistent snapshot at the moment it creates the
    slot, so the initial load has to happen here or not at all. The returned
    resources read the tables as of that snapshot; loading them gives the
    landing zone a complete starting state that the change stream then extends
    without a gap and without double-counting.

    Returns an empty list when the slot already exists (unless ``reset``).
    """
    if not reset and replication_is_initialised(slot_name, credentials):
        logger.info("Replication slot %r already exists; skipping initial snapshot.", slot_name)
        return []

    logger.info(
        "Initialising replication: slot=%s publication=%s schema=%s tables=%s",
        slot_name,
        publication_name,
        schema_name,
        ",".join(table_names),
    )
    snapshots = init_replication(
        slot_name=slot_name,
        pub_name=publication_name,
        schema_name=schema_name,
        table_names=tuple(table_names),
        credentials=credentials,
        publish="insert, update, delete",
        columns={table: dict(REPLICATION_METADATA_COLUMNS) for table in table_names},
        # "direct" reads the tables inside the slot's exported snapshot instead
        # of first copying them into temporary tables.
        initial_snapshot="direct",
        reset=reset,
    )
    if snapshots is None:
        return []
    if isinstance(snapshots, DltResource):
        return [snapshots]
    return list(snapshots)


def change_stream(
    *,
    slot_name: str,
    publication_name: str,
    credentials: ConnectionStringCredentials,
    target_batch_size: int = 2000,
    **kwargs: Any,
) -> DltResource:
    """Resource yielding the changes committed since the previous run.

    ``hard_delete=False`` is deliberate: a deleted row must stay in the landing
    zone carrying ``_dlt_deleted_ts`` so the SCD2 model downstream can close its
    validity window. With ``REPLICA IDENTITY FULL`` on the source table the
    deleted row still carries its last known values.
    """
    return replication_resource(
        slot_name=slot_name,
        pub_name=publication_name,
        credentials=credentials,
        target_batch_size=target_batch_size,
        flush_slot=True,
        hard_delete=False,
        **kwargs,
    )
