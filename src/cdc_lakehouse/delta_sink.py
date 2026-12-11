"""Delta Lake sink backed by delta-rs (``deltalake``), no JVM required.

It implements the exact merge contract of :mod:`cdc_lakehouse.merge` with a single
``MERGE`` statement::

    MERGE INTO target t USING batch s ON t.<pk> = s.<pk>
    WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *

Deletes arrive as rows with ``_is_deleted = true`` so they flow through the same
LSN guard. Idempotency across retries uses Delta *application transactions*
(``txnAppId``/``txnVersion``), the same mechanism Spark's ``foreachBatch`` +
``DataFrameWriter.option("txnVersion", batchId)`` relies on.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable, Sequence

import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

from cdc_lakehouse.envelope import ChangeEvent
from cdc_lakehouse.merge import MergeStats, to_target_row
from cdc_lakehouse.ordering import dedupe_latest

_META_TYPES = {
    "_lsn": pa.int64(),
    "_source_ts_ms": pa.int64(),
    "_op": pa.string(),
    "_is_deleted": pa.bool_(),
}


def _arrow_batch(rows: list[dict[str, Any]], target: pa.Schema | None) -> pa.Table:
    """Build an Arrow table aligned to the target schema (new columns appended)."""
    names: list[str] = []
    for r in rows:
        names.extend(k for k in r if k not in names)
    inferred = pa.Table.from_pylist([{n: r.get(n) for n in names} for r in rows]).schema
    fields: list[pa.Field] = []
    seen: set[str] = set()
    for f in target or []:
        fields.append(f)
        seen.add(f.name)
    for f in inferred:
        if f.name in seen:
            continue
        typ = _META_TYPES.get(f.name, f.type)
        if pa.types.is_null(typ):
            typ = pa.string()
        fields.append(pa.field(f.name, typ))
    schema = pa.schema(fields)
    return pa.Table.from_pylist([{f.name: r.get(f.name) for f in schema} for r in rows], schema=schema)


class DeltaSink:
    """One Delta table per source table, keyed by ``key_fields``."""

    def __init__(
        self,
        path: str | Path,
        key_fields: Sequence[str] = ("id",),
        app_id: str = "cdc-to-lakehouse",
    ) -> None:
        self.path = str(path)
        self.key_fields = tuple(key_fields)
        self.app_id = app_id

    def _table(self) -> DeltaTable | None:
        return DeltaTable(self.path) if DeltaTable.is_deltatable(self.path) else None

    def committed_batch_id(self) -> int | None:
        dt = self._table()
        return dt.transaction_version(self.app_id) if dt else None

    def merge(self, events: Iterable[ChangeEvent], batch_id: int | None = None) -> MergeStats:
        events = list(events)
        if batch_id is not None:
            done = self.committed_batch_id()
            if done is not None and batch_id <= done:
                return MergeStats(skipped_stale=len(events))
        latest = dedupe_latest(events)
        stats = MergeStats(collapsed_in_batch=len(events) - len(latest))
        if not latest:
            return stats
        rows = [to_target_row(ev) for ev in latest.values()]
        commit = (
            CommitProperties(app_transactions=[Transaction(self.app_id, batch_id)])
            if batch_id is not None
            else None
        )

        dt = self._table()
        if dt is None:
            batch = _arrow_batch(rows, None)
            write_deltalake(self.path, batch, mode="error", commit_properties=commit)
            stats.deleted = sum(1 for r in rows if r["_is_deleted"])
            stats.inserted = len(rows) - stats.deleted
            return stats

        target = pa.schema(dt.schema().to_arrow())
        batch = _arrow_batch(rows, target)
        on = " AND ".join(f"t.{k} = s.{k}" for k in self.key_fields)
        metrics = (
            dt.merge(
                batch,
                predicate=on,
                source_alias="s",
                target_alias="t",
                merge_schema=True,
                commit_properties=commit,
            )
            .when_matched_update_all(predicate="s._lsn > t._lsn")
            .when_not_matched_insert_all()
            .execute()
        )
        applied = int(metrics.get("num_target_rows_updated", 0)) + int(
            metrics.get("num_target_rows_inserted", 0)
        )
        stats.skipped_stale = len(rows) - applied
        stats.inserted = int(metrics.get("num_target_rows_inserted", 0))
        # delta-rs reports updates in aggregate; split them using the batch content.
        n_deletes = sum(1 for r in rows if r["_is_deleted"])
        stats.deleted = min(n_deletes, applied)
        stats.updated = max(0, int(metrics.get("num_target_rows_updated", 0)) - stats.deleted)
        return stats

    def all_rows(self) -> list[dict[str, Any]]:
        dt = self._table()
        if dt is None:
            return []
        rows = dt.to_pyarrow_table().to_pylist()
        return sorted(rows, key=lambda r: tuple(r[k] for k in self.key_fields))

    def current_rows(self) -> list[dict[str, Any]]:
        return [r for r in self.all_rows() if not r["_is_deleted"]]
