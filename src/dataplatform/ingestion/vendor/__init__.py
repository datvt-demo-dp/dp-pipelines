"""Vendored third-party dlt verified sources.

`pg_replication` is copied verbatim from dlt-hub/verified-sources (the dlt
`dlt init pg_replication` workflow copies sources into the project rather than
installing them from PyPI). It is unmodified so it can be re-synced from
upstream; all platform-specific behaviour lives in
`dataplatform.ingestion.landing` instead.

Re-sync with: `dlt init pg_replication duckdb` in a scratch directory, then copy
the resulting `pg_replication/` package over this one.
"""
