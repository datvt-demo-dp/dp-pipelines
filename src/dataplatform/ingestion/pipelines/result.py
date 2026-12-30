"""What every pipeline returns."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class IngestionResult:
    """What a pipeline run produced, for logs, notifications and tests."""

    pipeline_name: str
    row_counts: dict[str, int]
    summary: str
    #: Tables whose current rows this run loaded: all of them on a first run or
    #: reset, only the newly configured ones otherwise.
    backfilled_tables: tuple[str, ...] = ()

    @property
    def total_rows(self) -> int:
        """Rows landed across every table."""
        return sum(self.row_counts.values())
