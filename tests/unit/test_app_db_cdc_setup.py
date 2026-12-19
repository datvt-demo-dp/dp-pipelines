"""Which tables get (back)filled: first run, added table, reset, nothing to do."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import dlt
import pytest

from dataplatform.ingestion.sources import app_db_cdc as cdc


def _pipeline(state: dict[str, Any], landed: list[str]) -> Any:
    schema = SimpleNamespace(name="app_db_cdc", data_table_names=lambda **_: landed)
    return SimpleNamespace(state=state, default_schema=schema, default_schema_name=schema.name)


def test_recorded_tables_are_used_as_they_are() -> None:
    state = {"sources": {"app_db_cdc": {cdc.SNAPSHOTTED_TABLES_KEY: ["users"]}}}
    pipeline = _pipeline(state, landed=["users", "events"])
    assert cdc.snapshotted_tables(pipeline, slot_exists=True) == {"users"}


def test_empty_record_means_none_even_when_tables_have_landed() -> None:
    # What --reset leaves behind until its snapshot lands.
    state = {"sources": {"app_db_cdc": {cdc.SNAPSHOTTED_TABLES_KEY: []}}}
    pipeline = _pipeline(state, landed=["users"])
    assert cdc.snapshotted_tables(pipeline, slot_exists=True) == set()


def test_unrecorded_environment_with_a_slot_trusts_what_has_landed() -> None:
    # Loaded before the record existed: reloading these would double them.
    pipeline = _pipeline({}, landed=["users", "events"])
    assert cdc.snapshotted_tables(pipeline, slot_exists=True) == {"users", "events"}


def test_unrecorded_environment_without_a_slot_has_nothing() -> None:
    assert cdc.snapshotted_tables(_pipeline({}, landed=["users"]), slot_exists=False) == set()


def test_a_pipeline_that_never_ran_has_nothing(tmp_path: Path) -> None:
    # A real pipeline: asking it for a default schema it does not have raises.
    pipeline = dlt.pipeline("never_ran", pipelines_dir=str(tmp_path), destination="dummy")
    assert cdc.snapshotted_tables(pipeline, slot_exists=False) == set()
    assert cdc.snapshotted_tables(pipeline, slot_exists=True) == set()


class _Calls:
    def __init__(self) -> None:
        self.init: list[dict[str, Any]] = []
        self.waited = 0


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> _Calls:
    recorded = _Calls()

    def fake_init(**kwargs: Any) -> list[Any]:
        recorded.init.append(kwargs)
        return [dlt.resource([], name=name) for name in kwargs["table_names"]]

    def fake_wait(*_: Any, **__: Any) -> None:
        recorded.waited += 1

    monkeypatch.setattr(cdc, "init_replication", fake_init)
    monkeypatch.setattr(cdc, "wait_for_older_transactions", fake_wait)
    return recorded


def _setup(monkeypatch: pytest.MonkeyPatch, *, slot_exists: bool, **kwargs: Any) -> Any:
    monkeypatch.setattr(cdc, "replication_is_initialised", lambda *_: slot_exists)
    return cdc.initialise_replication(
        slot_name="s",
        publication_name="p",
        schema_name="app",
        table_names=("users", "events", "sessions"),
        credentials=SimpleNamespace(),  # type: ignore[arg-type]
        **kwargs,
    )


def test_first_run_snapshots_every_table_in_the_slots_snapshot(
    monkeypatch: pytest.MonkeyPatch, calls: _Calls
) -> None:
    setup = _setup(monkeypatch, slot_exists=False)
    assert setup.tables == ("users", "events", "sessions")
    assert setup.slot_created
    assert calls.waited == 0  # a new slot exports a consistent snapshot; nothing to wait for


def test_added_table_is_backfilled_alone_after_waiting(
    monkeypatch: pytest.MonkeyPatch, calls: _Calls
) -> None:
    setup = _setup(monkeypatch, slot_exists=True, snapshotted={"users", "events"})
    assert setup.tables == ("sessions",)
    assert not setup.slot_created
    assert calls.init[0]["table_names"] == ("sessions",)
    assert calls.init[0]["reset"] is False
    assert calls.waited == 1


def test_nothing_new_touches_nothing(monkeypatch: pytest.MonkeyPatch, calls: _Calls) -> None:
    setup = _setup(monkeypatch, slot_exists=True, snapshotted={"users", "events", "sessions"})
    assert setup.snapshots == []
    assert calls.init == []


def test_reset_snapshots_every_table_even_if_all_were_snapshotted(
    monkeypatch: pytest.MonkeyPatch, calls: _Calls
) -> None:
    setup = _setup(
        monkeypatch, slot_exists=True, snapshotted={"users", "events", "sessions"}, reset=True
    )
    assert setup.tables == ("users", "events", "sessions")
    assert calls.init[0]["reset"] is True
    assert calls.waited == 0


def test_backfill_rows_keep_the_replication_columns(
    monkeypatch: pytest.MonkeyPatch, calls: _Calls
) -> None:
    _setup(monkeypatch, slot_exists=True, snapshotted={"users"})
    assert set(calls.init[0]["columns"]) == {"events", "sessions"}
    assert set(calls.init[0]["columns"]["events"]) == {cdc.LSN_COLUMN, cdc.DELETED_AT_COLUMN}
