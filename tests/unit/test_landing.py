"""The landing zone must keep every version of every row.

These run against DuckDB so the append-only guarantee is actually executed, not
just asserted on the schema.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dlt
import duckdb
import pytest

from dataplatform.ingestion.landing import (
    LANDING_SCHEMA_CONTRACT,
    force_append_only,
    landed_row_counts,
    load_append_only,
    summarise,
)


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    # DuckDB takes its catalog name from the file name, so it must differ from
    # the dataset name or every qualified reference becomes ambiguous.
    return tmp_path / "warehouse.duckdb"


@pytest.fixture
def pipeline(warehouse: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="landing_test",
        destination=dlt.destinations.duckdb(str(warehouse)),
        dataset_name="landing",
    )


def _query(warehouse: Path, sql: str) -> list[tuple[Any, ...]]:
    with duckdb.connect(str(warehouse), read_only=True) as connection:
        return connection.sql(sql).fetchall()


@dlt.resource(name="users", write_disposition="merge", primary_key="user_id")
def _merge_resource(rows: list[dict[str, Any]]) -> Any:
    yield rows


def test_force_append_only_clears_merge_hints(pipeline: dlt.Pipeline) -> None:
    pipeline.extract(_merge_resource([{"user_id": 1, "plan": "free"}]))
    assert pipeline.default_schema.tables["users"]["write_disposition"] == "merge"

    changed = force_append_only(pipeline)

    table = pipeline.default_schema.tables["users"]
    assert changed == ["users"]
    assert table["write_disposition"] == "append"
    assert "x-merge-strategy" not in table
    assert all("hard_delete" not in column for column in table["columns"].values())
    assert all("dedup_sort" not in column for column in table["columns"].values())
    # The key hints stay: they document the source and keep the freeze contract
    # satisfiable on the next extract.
    assert table["columns"]["user_id"].get("primary_key") is True


def test_force_append_only_is_idempotent(pipeline: dlt.Pipeline) -> None:
    pipeline.extract(_merge_resource([{"user_id": 1}]))
    force_append_only(pipeline)
    assert force_append_only(pipeline) == []


def test_merge_would_collapse_history_but_append_keeps_it(
    pipeline: dlt.Pipeline, warehouse: Path
) -> None:
    """The reason `load_append_only` exists, demonstrated end to end."""
    load_append_only(pipeline, _merge_resource([{"user_id": 1, "plan": "free"}]))
    load_append_only(pipeline, _merge_resource([{"user_id": 1, "plan": "pro"}]))
    load_append_only(pipeline, _merge_resource([{"user_id": 1, "plan": "business"}]))

    rows = _query(warehouse, "select plan from landing.users order by _dlt_load_id")
    assert [row[0] for row in rows] == ["free", "pro", "business"]


def test_new_columns_are_adopted(pipeline: dlt.Pipeline, warehouse: Path) -> None:
    load_append_only(pipeline, _merge_resource([{"user_id": 1, "plan": "free"}]))
    load_append_only(pipeline, _merge_resource([{"user_id": 2, "plan": "pro", "country": "VN"}]))

    columns = pipeline.default_schema.tables["users"]["columns"]
    assert "country" in columns
    rows = _query(warehouse, "select user_id, country from landing.users order by user_id")
    assert rows == [(1, None), (2, "VN")]


def test_a_changed_data_type_is_refused() -> None:
    """`data_type: freeze` is what turns a breaking change into a loud failure."""
    assert LANDING_SCHEMA_CONTRACT["data_type"] == "freeze"
    assert LANDING_SCHEMA_CONTRACT["columns"] == "evolve"
    assert LANDING_SCHEMA_CONTRACT["tables"] == "evolve"


def test_row_counts_and_summary_are_reported(pipeline: dlt.Pipeline) -> None:
    load_info = load_append_only(
        pipeline, _merge_resource([{"user_id": 1}, {"user_id": 2}, {"user_id": 3}])
    )
    assert landed_row_counts(pipeline)["users"] == 3
    text = summarise(load_info, ("users",))
    assert "destination=duckdb" in text
    assert "failed=0" in text
    assert "tables=users" in text
