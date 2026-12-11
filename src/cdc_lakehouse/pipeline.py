"""A local, JVM-free micro-batch engine that mimics the Spark job end-to-end.

It consumes a *topic dump* (JSON Lines of Kafka records), and for every
micro-batch performs the same steps as ``spark/cdc_stream.py``'s ``foreachBatch``:

parse envelope -> DLQ on error -> drop tombstones -> watermark split (late rows to
quarantine) -> per-table LSN-guarded MERGE (idempotent via batch id) -> commit
checkpoint (offsets + watermark).

Checkpoint semantics follow Spark: if a checkpoint exists, ``starting_offsets`` /
``starting_timestamp_ms`` are ignored and processing resumes from the checkpoint.
A *replay* therefore means "new checkpoint location + new app id".
"""

from __future__ import annotations

import heapq
import json
import os
from collections import defaultdict
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from cdc_lakehouse.envelope import ChangeEvent, EnvelopeError, parse_envelope
from cdc_lakehouse.merge import MemoryTable, MergeStats, Sink
from cdc_lakehouse.ordering import Watermark


@dataclass(frozen=True)
class KafkaRecord:
    topic: str
    partition: int
    offset: int
    timestamp: int
    key: Any
    value: Any

    @property
    def tp(self) -> str:
        return f"{self.topic}:{self.partition}"


def read_topic_dump(path: str | Path) -> list[KafkaRecord]:
    """Load JSON-lines Kafka records.

    Accepts this repo's format (``timestamp``/``value``) and ``kcat -C -J`` output
    (``ts``/``payload``), so a live topic can be recorded and replayed locally.
    Lines starting with ``//`` are comments.
    """
    records = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("//"):
                continue
            d = json.loads(line)
            records.append(
                KafkaRecord(
                    topic=d["topic"],
                    partition=int(d.get("partition", 0)),
                    offset=int(d["offset"]),
                    timestamp=int(d.get("timestamp", d.get("ts", 0))),
                    key=d.get("key"),
                    value=d.get("value", d.get("payload")),
                )
            )
    return records


@dataclass
class Checkpoint:
    """Offsets (next offset to read per topic-partition), batch id and watermark."""

    path: Path
    batch_id: int = -1
    offsets: dict[str, int] = field(default_factory=dict)
    watermark: dict[str, Any] | None = None

    @classmethod
    def load(cls, path: str | Path) -> "Checkpoint | None":
        p = Path(path)
        if not p.exists():
            return None
        d = json.loads(p.read_text(encoding="utf-8"))
        return cls(p, d["batch_id"], d["offsets"], d.get("watermark"))

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(
                {"batch_id": self.batch_id, "offsets": self.offsets, "watermark": self.watermark},
                indent=2,
            ),
            encoding="utf-8",
        )
        os.replace(tmp, self.path)  # atomic rename, like Spark's commit log


@dataclass
class BatchResult:
    batch_id: int
    records: int
    stats: dict[str, MergeStats]
    late: list[ChangeEvent]
    dead_letters: list[dict[str, Any]]
    tombstones: int
    watermark_ms: int | None


SinkFactory = Callable[[str, Sequence[str]], Sink]


def memory_sink_factory(app_id: str = "cdc-to-lakehouse") -> SinkFactory:
    return lambda table, keys: MemoryTable(keys, app_id=app_id)


def delta_sink_factory(root: str | Path, app_id: str = "cdc-to-lakehouse") -> SinkFactory:
    from cdc_lakehouse.delta_sink import DeltaSink

    return lambda table, keys: DeltaSink(Path(root) / table, keys, app_id=app_id)


class LocalPipeline:
    def __init__(
        self,
        table_keys: Mapping[str, Sequence[str]],
        sink_factory: SinkFactory,
        checkpoint_path: str | Path | None = None,
        watermark_delay_ms: int = 10 * 60 * 1000,
        max_records_per_batch: int = 100,
    ) -> None:
        self.table_keys = {t: tuple(k) for t, k in table_keys.items()}
        self.sinks: dict[str, Sink] = {t: sink_factory(t, k) for t, k in self.table_keys.items()}
        self.max_records_per_batch = max_records_per_batch
        self.quarantine: list[ChangeEvent] = []
        self.dead_letters: list[dict[str, Any]] = []

        existing = Checkpoint.load(checkpoint_path) if checkpoint_path else None
        self.resumed = existing is not None
        self.checkpoint = existing or Checkpoint(Path(checkpoint_path or "_unused_checkpoint.json"))
        self._persist = checkpoint_path is not None
        self.watermark = (
            Watermark.from_dict(self.checkpoint.watermark)
            if self.checkpoint.watermark
            else Watermark(delay_ms=watermark_delay_ms)
        )

    # -- source -----------------------------------------------------------------
    def _select(
        self,
        records: Iterable[KafkaRecord],
        starting_offsets: Mapping[str, int] | None,
        starting_timestamp_ms: int | None,
    ) -> list[KafkaRecord]:
        records = sorted(records, key=lambda r: (r.topic, r.partition, r.offset))
        if self.resumed:
            start = self.checkpoint.offsets
            return [r for r in records if r.offset >= start.get(r.tp, 0)]
        if starting_offsets:
            return [r for r in records if r.offset >= starting_offsets.get(r.tp, 0)]
        if starting_timestamp_ms is not None:
            return [r for r in records if r.timestamp >= starting_timestamp_ms]
        return records

    @staticmethod
    def _interleave(records: list[KafkaRecord]) -> list[KafkaRecord]:
        """Merge partitions by broker timestamp while preserving per-partition order."""
        parts: dict[str, list[KafkaRecord]] = defaultdict(list)
        for r in records:
            parts[r.tp].append(r)
        return list(heapq.merge(*parts.values(), key=lambda r: r.timestamp))

    # -- processing -------------------------------------------------------------
    def process_batch(self, batch: list[KafkaRecord]) -> BatchResult:
        batch_id = self.checkpoint.batch_id + 1
        events: list[ChangeEvent] = []
        dlq: list[dict[str, Any]] = []
        tombstones = 0
        for rec in batch:
            table = rec.topic.rsplit(".", 1)[-1]
            keys = self.table_keys.get(table)
            if keys is None:
                dlq.append({"record": rec.__dict__, "error": f"no sink configured for {table!r}"})
                continue
            try:
                ev = parse_envelope(
                    rec.value,
                    key=rec.key,
                    key_fields=keys,
                    kafka_offset=rec.offset,
                    kafka_partition=rec.partition,
                )
            except EnvelopeError as exc:
                dlq.append({"record": rec.__dict__, "error": str(exc)})
                continue
            if ev is None:
                tombstones += 1
                continue
            events.append(ev if ev.table == table else replace(ev, table=table))

        on_time, late = self.watermark.split(events)
        by_table: dict[str, list[ChangeEvent]] = defaultdict(list)
        for ev in on_time:
            by_table[ev.table].append(ev)
        stats = {t: self.sinks[t].merge(evs, batch_id=batch_id) for t, evs in by_table.items()}

        # Commit: the sink writes are idempotent per batch id, so a crash between
        # the sink commit and this checkpoint write only causes a harmless re-run.
        self.watermark.advance(events)
        for rec in batch:
            self.checkpoint.offsets[rec.tp] = max(self.checkpoint.offsets.get(rec.tp, 0), rec.offset + 1)
        self.checkpoint.batch_id = batch_id
        self.checkpoint.watermark = self.watermark.to_dict()
        if self._persist:
            self.checkpoint.save()

        self.quarantine.extend(late)
        self.dead_letters.extend(dlq)
        return BatchResult(batch_id, len(batch), stats, late, dlq, tombstones, self.watermark.value_ms)

    def run(
        self,
        records: Iterable[KafkaRecord],
        starting_offsets: Mapping[str, int] | None = None,
        starting_timestamp_ms: int | None = None,
    ) -> list[BatchResult]:
        selected = self._interleave(self._select(records, starting_offsets, starting_timestamp_ms))
        n = self.max_records_per_batch
        return [self.process_batch(selected[i : i + n]) for i in range(0, len(selected), n)]
