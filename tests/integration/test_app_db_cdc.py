"""End-to-end CDC: bootstrap, inserts, updates, hard deletes, schema evolution.

Runs against a real Postgres with `wal_level=logical` (the compose stack
locally, a container in CI) and lands into DuckDB, so the whole ingestion path
is executed without needing Snowflake credentials.

Every test here starts from a database with no publication and no replication
slot, because that is now the only way CDC is ever set up: there is no
`init-replication` command and no bootstrap DAG. The first scheduled run creates
the slot and loads the snapshot Postgres exports with it, and if that stopped
being true the failure would be silent -- green runs against an empty landing
zone -- so it is asserted rather than assumed.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import psycopg2
import pytest

from dataplatform.ingestion.pipelines import run_app_db_cdc
from dataplatform.ingestion.settings import Settings

pytestmark = pytest.mark.integration


@pytest.fixture
def unique() -> str:
    """A suffix so repeated runs never collide on slot or publication names."""
    return uuid.uuid4().hex[:8]


@pytest.fixture
def source(appdb_dsn: str, unique: str) -> Iterator[str]:
    """A throwaway schema with one replicated table, dropped afterwards."""
    schema = f"cdc_{unique}"
    _execute(
        appdb_dsn,
        f"CREATE SCHEMA {schema}",
        f"CREATE TABLE {schema}.users ("
        " user_id integer PRIMARY KEY, email text, plan text, status text)",
        f"ALTER TABLE {schema}.users REPLICA IDENTITY FULL",
        f"INSERT INTO {schema}.users VALUES"
        " (1, 'a@example.com', 'free', 'active'),"
        " (2, 'b@example.com', 'pro', 'active')",
    )
    try:
        yield schema
    finally:
        _execute(appdb_dsn, f"DROP SCHEMA IF EXISTS {schema} CASCADE")


@pytest.fixture
def settings(appdb_dsn: str, source: str, unique: str, tmp_path: Path) -> Settings:
    return Settings(
        environment="local",
        destination="duckdb",
        duckdb_path=str(tmp_path / "warehouse.duckdb"),
        landing_schema="landing",
        appdb_dsn=appdb_dsn,
        appdb_schema=source,
        appdb_tables="users",
        replication_slot=f"test_slot_{unique}",
        replication_publication=f"test_pub_{unique}",
    )


@pytest.fixture(autouse=True)
def _drop_replication_objects(appdb_dsn: str, settings: Settings) -> Iterator[None]:
    yield
    _execute(
        appdb_dsn,
        f"DROP PUBLICATION IF EXISTS {settings.replication_publication}",
        f"SELECT pg_drop_replication_slot('{settings.replication_slot}')"
        f" FROM pg_replication_slots WHERE slot_name = '{settings.replication_slot}'",
    )


def _execute(dsn: str, *statements: str) -> None:
    with psycopg2.connect(dsn) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)


def _slot_exists(dsn: str, slot_name: str) -> bool:
    with psycopg2.connect(dsn) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (slot_name,))
        return cursor.fetchone() is not None


def _landed(settings: Settings, columns: str = "*") -> list[dict[str, Any]]:
    with duckdb.connect(settings.duckdb_path, read_only=True) as connection:
        relation = connection.sql(
            f"select {columns} from landing.users"
            " order by coalesce(_dlt_lsn, 0), _dlt_load_id::double"
        )
        names = relation.columns
        return [dict(zip(names, row, strict=True)) for row in relation.fetchall()]


def test_the_first_run_sets_replication_up_by_itself(settings: Settings, appdb_dsn: str) -> None:
    """No bootstrap step: a scheduled run against a fresh database is enough.

    Postgres exports a consistent snapshot *only* at the moment it creates the
    slot, so the run that creates the slot is the only run that can load the
    pre-existing rows. Asserting the slot's absence beforehand is the point --
    otherwise this test would pass against an environment somebody had already
    prepared, which is exactly the situation it exists to rule out.
    """
    assert not _slot_exists(appdb_dsn, settings.replication_slot)

    result = run_app_db_cdc(settings)

    assert result.initial_snapshot is True
    assert _slot_exists(appdb_dsn, settings.replication_slot)
    rows = _landed(settings, "user_id, email, plan")
    assert sorted(row["user_id"] for row in rows) == [1, 2]


def test_replication_metadata_columns_exist_from_the_first_load(settings: Settings) -> None:
    """A fresh environment with no changes yet must still have `_dlt_lsn`.

    Downstream models order the CDC log by it, so the column has to exist
    before the first change arrives, not after.
    """
    run_app_db_cdc(settings)

    rows = _landed(settings, "user_id, _dlt_lsn, _dlt_deleted_ts")
    assert len(rows) == 2
    assert all(row["_dlt_lsn"] is None for row in rows)
    assert all(row["_dlt_deleted_ts"] is None for row in rows)


def test_every_change_lands_as_its_own_row(settings: Settings, appdb_dsn: str, source: str) -> None:
    run_app_db_cdc(settings)

    _execute(
        appdb_dsn,
        f"UPDATE {source}.users SET plan = 'pro' WHERE user_id = 1",
        f"UPDATE {source}.users SET plan = 'business' WHERE user_id = 1",
        f"INSERT INTO {source}.users VALUES (3, 'c@example.com', 'free', 'active')",
        f"DELETE FROM {source}.users WHERE user_id = 2",
    )
    result = run_app_db_cdc(settings)

    assert result.initial_snapshot is False, "the slot already exists on the second run"
    rows = _landed(settings, "user_id, plan, _dlt_deleted_ts")

    # Two updates to the same key in a single run must both survive: this is
    # exactly what a merge landing table would have collapsed.
    user_one_plans = [row["plan"] for row in rows if row["user_id"] == 1]
    assert user_one_plans == ["free", "pro", "business"]

    # A hard delete stays as a row carrying the deletion timestamp, so the SCD2
    # model downstream can close the validity window.
    deleted = [row for row in rows if row["user_id"] == 2 and row["_dlt_deleted_ts"] is not None]
    assert len(deleted) == 1

    assert any(row["user_id"] == 3 for row in rows)


def test_a_new_source_column_is_adopted(settings: Settings, appdb_dsn: str, source: str) -> None:
    run_app_db_cdc(settings)

    _execute(
        appdb_dsn,
        f"ALTER TABLE {source}.users ADD COLUMN country text",
        f"UPDATE {source}.users SET country = 'VN' WHERE user_id = 1",
    )
    run_app_db_cdc(settings)

    rows = _landed(settings, "user_id, country")
    assert any(row.get("country") == "VN" for row in rows)
    # Rows that landed before the column existed keep NULL rather than failing.
    assert any(row.get("country") is None for row in rows)


def test_a_run_with_no_changes_is_a_no_op(settings: Settings) -> None:
    run_app_db_cdc(settings)
    before = len(_landed(settings, "user_id"))

    result = run_app_db_cdc(settings)

    assert result.total_rows == 0
    assert len(_landed(settings, "user_id")) == before
