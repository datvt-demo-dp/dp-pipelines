#!/usr/bin/env python3
"""Prints what is in the local DuckDB landing zone.

A quick way to see that the append-only guarantee is holding: several rows for
the same key, deletions still present with `_dlt_deleted_ts`, and a restated
advertising day carrying more than one revision.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import duckdb

DEFAULT_PATH = os.environ.get("DP_DUCKDB_PATH", "./.local/warehouse.duckdb")


def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PATH)
    if not path.exists():
        print(f"No landing database at {path}. Run `make ingest-app-db` first.", file=sys.stderr)
        return 1

    with duckdb.connect(str(path), read_only=True) as connection:
        tables = connection.sql(
            "select table_schema, table_name from information_schema.tables"
            " where table_schema not in ('information_schema', 'pg_catalog')"
            " and table_name not like '\\_dlt%' escape '\\'"
            " order by 1, 2"
        ).fetchall()
        if not tables:
            print("The landing zone is empty.")
            return 0

        for schema, table in tables:
            qualified = f'"{schema}"."{table}"'
            count = connection.sql(f"select count(*) from {qualified}").fetchall()[0][0]
            print(f"\n{schema}.{table}  ({count} rows)")
            columns = [row[0] for row in connection.sql(f"describe {qualified}").fetchall()]
            print(f"  columns: {', '.join(columns)}")

            if "_dlt_deleted_ts" in columns:
                deleted = connection.sql(
                    f"select count(*) from {qualified} where _dlt_deleted_ts is not null"
                ).fetchall()[0][0]
                print(f"  deleted rows retained: {deleted}")

            key = next(
                (name for name in ("user_id", "campaign_id", "subscription_id") if name in columns),
                None,
            )
            if key:
                versions = connection.sql(
                    f"select count(*) from (select {key} from {qualified}"
                    f" group by {key} having count(*) > 1)"
                ).fetchall()[0][0]
                print(f"  keys with more than one version: {versions}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
