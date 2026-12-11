"""Merge semantics for applying CDC events to a target table.

The target keeps one row per primary key plus metadata columns:

``_lsn``           source LSN of the change that produced the row (the version guard)
``_source_ts_ms``  commit timestamp at the source
``_op``            last Debezium op applied (c/u/d/r)
``_is_deleted``    soft-delete flag

Rules (identical for the in-memory table, the delta-rs sink and the Spark job):

1. Collapse the batch to the newest event per key (by LSN).
2. Key not in target -> insert (a delete inserts a *tombstone row*).
3. Key in target and ``event.lsn > target._lsn`` -> overwrite the row
   (a delete sets ``_is_deleted = true`` and keeps the last known values).
4. Otherwise the event is stale or a duplicate -> skip.

Soft deletes are what make rule 4 safe: if a hard delete removed the row, a
stale, re-delivered insert for that key would resurrect it. Tombstone rows are
purged later by a retention job once no older event can arrive (see DESIGN.md).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Protocol, Sequence

from cdc_lakehouse.envelope import ChangeEvent
from cdc_lakehouse.ordering import dedupe_latest

META_COLUMNS = ("_lsn", "_source_ts_ms", "_op", "_is_deleted")


@dataclass
class MergeStats:
    inserted: int = 0
    updated: int = 0
    deleted: int = 0
    skipped_stale: int = 0
    collapsed_in_batch: int = 0

    def __add__(self, other: "MergeStats") -> "MergeStats":
        return MergeStats(
            self.inserted + other.inserted,
            self.updated + other.updated,
            self.deleted + other.deleted,
            self.skipped_stale + other.skipped_stale,
            self.collapsed_in_batch + other.collapsed_in_batch,
        )


def to_target_row(ev: ChangeEvent) -> dict[str, Any]:
    """Project an event to the target-row shape (business columns + metadata)."""
    row = ev.row
    row.update(
        _lsn=ev.lsn,
        _source_ts_ms=ev.source_ts_ms,
        _op=ev.op,
        _is_deleted=ev.is_delete,
    )
    return row


class Sink(Protocol):
    key_fields: Sequence[str]

    def merge(self, events: Iterable[ChangeEvent], batch_id: int | None = None) -> MergeStats: ...

    def committed_batch_id(self) -> int | None: ...

    def all_rows(self) -> list[dict[str, Any]]: ...

    def current_rows(self) -> list[dict[str, Any]]: ...


class MemoryTable:
    """Reference implementation of the merge contract, used as a test oracle."""

    def __init__(self, key_fields: Sequence[str] = ("id",), app_id: str = "cdc-to-lakehouse") -> None:
        self.key_fields = tuple(key_fields)
        self.app_id = app_id
        self.rows: dict[tuple, dict[str, Any]] = {}
        self.columns: list[str] = []
        self.app_versions: dict[str, int] = {}

    def committed_batch_id(self) -> int | None:
        return self.app_versions.get(self.app_id)

    def _evolve(self, row: dict[str, Any]) -> None:
        for col in row:
            if col not in self.columns:
                self.columns.append(col)

    def merge(self, events: Iterable[ChangeEvent], batch_id: int | None = None) -> MergeStats:
        events = list(events)
        if batch_id is not None:
            done = self.committed_batch_id()
            if done is not None and batch_id <= done:
                return MergeStats(skipped_stale=len(events))
        latest = dedupe_latest(events)
        stats = MergeStats(collapsed_in_batch=len(events) - len(latest))
        for ev in latest.values():
            new = to_target_row(ev)
            self._evolve(new)
            cur = self.rows.get(ev.key)
            if cur is None:
                self.rows[ev.key] = new
                if ev.is_delete:
                    stats.deleted += 1
                else:
                    stats.inserted += 1
            elif ev.lsn > cur["_lsn"]:
                self.rows[ev.key] = new
                if ev.is_delete:
                    stats.deleted += 1
                elif cur["_is_deleted"]:
                    stats.inserted += 1
                else:
                    stats.updated += 1
            else:
                stats.skipped_stale += 1
        if batch_id is not None:
            self.app_versions[self.app_id] = batch_id
        return stats

    def all_rows(self) -> list[dict[str, Any]]:
        """Every row including tombstones, with a stable column set."""
        out = []
        for key in sorted(self.rows):
            r = self.rows[key]
            out.append({c: r.get(c) for c in self.columns})
        return out

    def current_rows(self) -> list[dict[str, Any]]:
        """The 'live' view: what a consumer of the table should see."""
        return [r for r in self.all_rows() if not r["_is_deleted"]]
