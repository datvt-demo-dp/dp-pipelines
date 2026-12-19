"""`force_append_only` must leave named tables alone (the reset snapshot replaces)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import dlt

from dataplatform.ingestion.landing import force_append_only


def _pipeline() -> Any:
    schema = dlt.Schema("landing_test")
    for name in ("users", "events"):
        schema.update_table(
            {
                "name": name,
                "write_disposition": "merge",
                "columns": {"id": {"name": "id", "data_type": "bigint"}},
            }
        )
    return SimpleNamespace(default_schema=schema)


def test_every_table_becomes_append_only() -> None:
    pipeline = _pipeline()
    force_append_only(pipeline)
    tables = pipeline.default_schema.tables
    assert tables["users"]["write_disposition"] == "append"
    assert tables["events"]["write_disposition"] == "append"


def test_kept_tables_keep_their_disposition() -> None:
    pipeline = _pipeline()
    pipeline.default_schema.tables["users"]["write_disposition"] = "replace"
    force_append_only(pipeline, keep=["users"])
    tables = pipeline.default_schema.tables
    assert tables["users"]["write_disposition"] == "replace"
    assert tables["events"]["write_disposition"] == "append"
