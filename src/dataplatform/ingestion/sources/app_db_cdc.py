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
import time
from collections.abc import Collection, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from typing import Any

import dlt
import psycopg2
from dlt.common.schema.typing import TColumnSchema
from dlt.extract.resource import DltResource
from dlt.sources.credentials import ConnectionStringCredentials
from pg_replication import (
    init_replication,
    replication_resource,
    replication_slot_exists,
)

logger = logging.getLogger(__name__)


#: dlt configuration section the packaged source resolves its credentials from.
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

    Also exports the dlt configuration key the packaged source reads. Some of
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


#: Key, in the pipeline's source state, of the tables whose current rows have
#: been landed. It is written *inside* the load that lands them (see
#: `snapshot_state_marker`), so it is committed with the data or not at all.
SNAPSHOTTED_TABLES_KEY = "snapshotted_tables"


def snapshotted_tables(pipeline: dlt.Pipeline, *, slot_exists: bool) -> set[str]:
    """Tables whose starting state is already in the landing zone.

    Call after ``pipeline.sync_destination()``, so the state is the destination's
    and not whatever an empty working directory happens to hold.

    The key is absent in an environment loaded before this was recorded. If the
    slot exists there, whatever has landed *was* snapshotted, so that is the
    answer; without this, the first run after an upgrade would load a second
    copy of every table. An empty list is different from an absent key: it is
    what ``--reset`` leaves behind until its snapshot lands, and means "none".
    """
    if pipeline.default_schema_name is None:
        # Nothing has ever been loaded, so there is no schema to ask either.
        return set()
    sources = pipeline.state.get("sources", {})
    source_state = sources.get(pipeline.default_schema.name, {})
    recorded = source_state.get(SNAPSHOTTED_TABLES_KEY)
    if recorded is not None:
        return set(recorded)
    if not slot_exists:
        return set()
    return set(pipeline.default_schema.data_table_names(seen_data_only=True))


def snapshot_state_marker(tables: Collection[str], *, replace: bool = False) -> DltResource:
    """A resource that yields no rows and records ``tables`` as snapshotted.

    dlt commits state with the load package of the extract that changed it. Put
    this in the same extract as the snapshot resources and the record lands
    atomically with the rows it describes: a load that fails leaves the tables
    unrecorded, so the next run backfills them again. Mutating
    ``pipeline.state`` from outside an extract does not persist, which is why
    this is a resource.

    ``replace=True`` overwrites the record instead of extending it. With no
    tables that is how ``--reset`` writes down its intent, as a package of its
    own and before anything is destroyed.
    """
    recorded = sorted(tables)

    @dlt.resource(name="_dp_snapshot_state")
    def marker() -> Any:
        state = dlt.current.source_state()
        previous = [] if replace else state.get(SNAPSHOTTED_TABLES_KEY, [])
        state[SNAPSHOTTED_TABLES_KEY] = sorted({*previous, *recorded})
        return
        yield  # makes this a generator that yields nothing

    return marker()


def wait_for_older_transactions(
    credentials: ConnectionStringCredentials,
    *,
    timeout_seconds: float,
    poll_seconds: float = 1.0,
) -> None:
    """Blocks until every transaction open *right now* has finished.

    Needed between publishing a table and reading it. The slot decodes a
    transaction with the catalog as it was when that transaction started, so a
    transaction that began *before* the table was published never emits that
    table's changes -- and if it commits after the read, the read missed them
    too. The change is then in neither place and the landing row stays stale
    until the next change to the same key, which for a quiet row may be never.
    Once every transaction that was open at the publication change has ended,
    each later change is either already visible to the read or will be
    streamed, because its transaction began after the table was published.

    Raises rather than reading anyway: a transaction held open for minutes is
    exactly the case that loses data, and the run is safe to repeat.
    """
    deadline = time.monotonic() + timeout_seconds
    with closing(psycopg2.connect(credentials.to_native_representation())) as conn:
        conn.autocommit = True  # every statement then takes a fresh snapshot
        with conn.cursor() as cur:
            cur.execute("SELECT pg_snapshot_xmax(pg_current_snapshot())::text")
            horizon = cur.fetchone()[0]  # type: ignore[index]
            waited = False
            while True:
                # xmin is the oldest transaction still running; once it reaches
                # the horizon, everything that was open at the start has ended.
                cur.execute(
                    "SELECT pg_snapshot_xmin(pg_current_snapshot()) >= %s::xid8", (horizon,)
                )
                if cur.fetchone()[0]:  # type: ignore[index]
                    return
                if not waited:
                    logger.info(
                        "Waiting for transactions that began before the publication change."
                    )
                    waited = True
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        "Transactions that began before the new table was published are still "
                        f"open after {timeout_seconds:.0f}s. Reading the table now could miss "
                        "their changes. Nothing was loaded; the next run repeats this safely."
                    )
                time.sleep(poll_seconds)


@dataclass
class ReplicationSetup:
    """What `initialise_replication` decided the landing zone still needs."""

    #: Resources that read the current rows of ``tables``.
    snapshots: list[DltResource] = field(default_factory=list)
    #: Tables those resources cover.
    tables: tuple[str, ...] = ()
    #: True when the slot was (re)created, so the snapshot is its exported one.
    slot_created: bool = False


def initialise_replication(
    *,
    slot_name: str,
    publication_name: str,
    schema_name: str,
    table_names: Sequence[str],
    credentials: ConnectionStringCredentials,
    snapshotted: Collection[str] = (),
    reset: bool = False,
    open_transaction_wait_seconds: float = 300,
) -> ReplicationSetup:
    """Makes the publication and slot match the configuration; says what to load.

    * **No slot, or ``reset``:** creates the slot and publication and returns a
      resource for every table, read inside the snapshot Postgres exports at
      the moment it creates the slot. The change stream then continues from
      exactly that point.
    * **Slot exists, some configured tables are not in ``snapshotted``:** adds
      them to the publication, then returns resources that read their current
      rows. Nothing is exported for an existing slot, so these reads overlap
      the changes the stream replays afterwards. That is safe because the rows
      carry no LSN and so sort *before* every streamed change: the stream wins,
      and an overlap is a repeated row that the downstream hash comparison
      drops. The publication is changed *before* the read, and the read waits
      for transactions already open at that moment (see
      `wait_for_older_transactions`), so no change can fall between the two.
    * **Otherwise:** nothing to do.

    Do not give the backfill rows an LSN of their own. Rows are stamped with
    the LSN of the individual change, not of its commit, so a transaction that
    was open during the read has changes with a *lower* LSN than any stamp
    taken at read time, and the stale backfill row would sort after them.
    """
    slot_exists = replication_is_initialised(slot_name, credentials)
    create = reset or not slot_exists
    tables = tuple(table_names)
    if not create:
        tables = tuple(t for t in table_names if t not in set(snapshotted))
        if not tables:
            logger.info("Replication slot %r exists and every table is snapshotted.", slot_name)
            return ReplicationSetup()

    logger.info(
        "%s: slot=%s publication=%s schema=%s tables=%s",
        "Initialising replication" if create else "Backfilling added tables",
        slot_name,
        publication_name,
        schema_name,
        ",".join(tables),
    )
    snapshots = init_replication(
        slot_name=slot_name,
        pub_name=publication_name,
        schema_name=schema_name,
        table_names=tables,
        credentials=credentials,
        publish="insert, update, delete",
        columns={table: dict(REPLICATION_METADATA_COLUMNS) for table in tables},
        # "direct" reads the tables without first copying them into temporary
        # ones. On a new slot that is inside its exported snapshot; on an
        # existing one it reads them as they are.
        initial_snapshot="direct",
        reset=reset,
    )
    if snapshots is None:
        return ReplicationSetup(slot_created=create)
    if not create:
        wait_for_older_transactions(credentials, timeout_seconds=open_transaction_wait_seconds)
    resources = [snapshots] if isinstance(snapshots, DltResource) else list(snapshots)
    return ReplicationSetup(snapshots=resources, tables=tables, slot_created=create)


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
