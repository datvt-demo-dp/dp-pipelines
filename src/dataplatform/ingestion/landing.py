"""Append-only landing zone helpers.

dlt's `pg_replication` source emits per-table hints that set
`write_disposition="merge"`, because its normal job is to keep a destination
table in step with the source. This platform wants the opposite: the landing
zone is an immutable log of every change, and the SCD2 history is derived from
it downstream by dbt. A merge landing table would collapse several changes to
the same key within one run into only the last one, and a hard delete would
erase the row entirely -- both lose history that cannot be recovered.

`load_append_only` therefore splits dlt's run into its three steps and rewrites
the schema between extract and normalize, using only public dlt APIs so the
vendored source stays byte-identical to upstream.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Sequence
from typing import Any, cast

import dlt
from dlt.common.pipeline import LoadInfo
from dlt.common.schema.typing import TSchemaContract, TTableSchema

logger = logging.getLogger(__name__)

#: Columns dlt's replication source adds to every landed row.
LSN_COLUMN = "_dlt_lsn"
DELETED_AT_COLUMN = "_dlt_deleted_ts"

#: New tables and columns are adopted automatically; a changed data type stops
#: the load loudly instead of silently coercing or dropping data.
LANDING_SCHEMA_CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}


def force_append_only(pipeline: dlt.Pipeline, *, keep: Collection[str] = ()) -> list[str]:
    """Rewrites every data table in the pipeline schema to append-only.

    Only the hints that change *write* behaviour are touched:

    * ``write_disposition`` becomes ``append``;
    * the merge strategy is cleared, so dlt does not emit a MERGE statement;
    * ``hard_delete`` is cleared, so a delete is never applied to the landing
      table -- it has to stay as a row carrying ``_dlt_deleted_ts``;
    * ``dedup_sort`` is cleared, so several changes to the same key in one run
      are all kept rather than collapsed to the last one.

    The ``primary_key`` and ``nullable`` hints are deliberately left alone. In
    append mode they do not affect what is written (no destination here
    enforces them), they document the source's keys in the landing schema, and
    rewriting them would make every subsequent extract look like a column
    change to the ``data_type: freeze`` contract and fail the load.

    ``keep`` names tables to leave exactly as extracted. ``--reset`` uses it for
    its snapshot, which has to *replace* the table (truncate and insert in one
    load) so the rebuild is atomic and an interrupted one leaves the old rows.
    The next run's call puts those tables back to append.

    Returns the table names whose write disposition actually changed.
    """
    schema = pipeline.default_schema
    changed: list[str] = []
    # `include_incomplete=True` matters: on the very first extract a table whose
    # columns are still hint-only would otherwise be skipped and that first load
    # would run as a MERGE, collapsing any repeated key inside the first batch.
    for name in schema.data_table_names(seen_data_only=False, include_incomplete=True):
        if name in keep:
            continue
        table: TTableSchema = schema.tables[name]
        if table.get("write_disposition") != "append":
            changed.append(name)
        table["write_disposition"] = "append"
        # `x-` keys are dlt schema extensions and are not in the TypedDict.
        cast(dict[str, Any], table).pop("x-merge-strategy", None)
        for column in table["columns"].values():
            column.pop("hard_delete", None)
            column.pop("dedup_sort", None)
    if changed:
        logger.info("Landing tables forced to append-only: %s", ", ".join(sorted(changed)))
    return changed


def load_append_only(
    pipeline: dlt.Pipeline,
    data: Any,
    *,
    table_name: str | None = None,
    write_disposition: str = "append",
    schema_contract: TSchemaContract | None = None,
    keep_disposition: Collection[str] = (),
) -> LoadInfo:
    """Runs a dlt pipeline so the destination tables stay append-only.

    Equivalent to `pipeline.run(...)` except that the schema is rewritten to
    append-only after extract, which is the only point where dlt's dynamic
    per-table hints are visible and still changeable.
    """
    extract_kwargs: dict[str, Any] = {
        "write_disposition": write_disposition,
        "schema_contract": schema_contract or LANDING_SCHEMA_CONTRACT,
    }
    if table_name:
        extract_kwargs["table_name"] = table_name
    # `pipeline.run` restores the pipeline's state and schema from the destination
    # before it extracts; calling extract/normalize/load by hand skips that. A
    # Fargate task starts with an empty working directory, so without this every
    # run began from nothing: the CDC run had no `last_commit_lsn` and never
    # confirmed the replication slot (WAL piled up on the database), and the ads
    # API run lost its incremental cursor and re-landed everything each time.
    pipeline.sync_destination()
    pipeline.extract(data, **extract_kwargs)
    force_append_only(pipeline, keep=keep_disposition)
    pipeline.normalize()
    return pipeline.load()


def landed_row_counts(pipeline: dlt.Pipeline) -> dict[str, int]:
    """Row counts of the last normalize step, keyed by table.

    dlt's own bookkeeping tables are excluded. `_dlt_pipeline_state` gets a row
    whenever the run advanced the pipeline's state -- which a CDC run does every
    time it flushes the replication slot, changes or no changes -- so counting it
    makes a genuinely empty run report that it landed something. That is the one
    number anybody reads to decide whether a pipeline is doing anything.
    """
    normalize_info = pipeline.last_trace.last_normalize_info if pipeline.last_trace else None
    if normalize_info is None:
        return {}
    return {
        table: count
        for table, count in normalize_info.row_counts.items()
        if not table.startswith("_dlt")
    }


def summarise(load_info: LoadInfo, tables: Sequence[str] | None = None) -> str:
    """One-line human summary of a load, for logs and Discord messages."""
    packages = len(load_info.load_packages)
    failed = sum(1 for package in load_info.load_packages if package.jobs.get("failed_jobs"))
    scope = f" tables={','.join(tables)}" if tables else ""
    return (
        f"destination={load_info.destination_name} dataset={load_info.dataset_name}"
        f" packages={packages} failed={failed}{scope}"
    )
