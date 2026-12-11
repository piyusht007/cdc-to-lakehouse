"""Ordering, de-duplication and event-time watermarking.

* :func:`dedupe_latest` collapses a micro-batch to the newest change per key, so a
  single MERGE never sees two source rows for the same target row.
* :class:`Watermark` mirrors Spark's ``withWatermark`` semantics: the watermark
  for batch *N* is ``max(event_time seen in batches < N) - delay``. Records whose
  event time is older than the watermark are *late*; instead of dropping them
  silently we route them to a quarantine so they can be reconciled.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Hashable, Iterable

from cdc_lakehouse.envelope import ChangeEvent


def dedupe_latest(events: Iterable[ChangeEvent]) -> dict[Hashable, ChangeEvent]:
    """Return the newest event per ``(table, key)`` using the source LSN order.

    Exact duplicates (same LSN, e.g. from an at-least-once replay) collapse to
    one entry; the first occurrence wins, which is deterministic for a given input.
    """
    latest: dict[Hashable, ChangeEvent] = {}
    for ev in events:
        k = (ev.table, ev.key)
        cur = latest.get(k)
        if cur is None or ev.order_key > cur.order_key:
            latest[k] = ev
    return latest


@dataclass
class Watermark:
    """Event-time watermark with a fixed allowed delay (milliseconds)."""

    delay_ms: int
    max_event_time_ms: int | None = None

    @property
    def value_ms(self) -> int | None:
        if self.max_event_time_ms is None:
            return None
        return self.max_event_time_ms - self.delay_ms

    def split(self, events: Iterable[ChangeEvent]) -> tuple[list[ChangeEvent], list[ChangeEvent]]:
        """Split a batch into ``(on_time, late)`` using the *current* watermark.

        Snapshot reads are never considered late: their ``ts_ms`` is the snapshot
        time, not a commit time, and they must always be applied.
        """
        wm = self.value_ms
        on_time: list[ChangeEvent] = []
        late: list[ChangeEvent] = []
        for ev in events:
            if wm is not None and not ev.snapshot and ev.source_ts_ms < wm:
                late.append(ev)
            else:
                on_time.append(ev)
        return on_time, late

    def advance(self, events: Iterable[ChangeEvent]) -> None:
        """Advance after a batch commits (watermarks never move backwards)."""
        for ev in events:
            if self.max_event_time_ms is None or ev.source_ts_ms > self.max_event_time_ms:
                self.max_event_time_ms = ev.source_ts_ms

    def to_dict(self) -> dict[str, int | None]:
        return {"delay_ms": self.delay_ms, "max_event_time_ms": self.max_event_time_ms}

    @classmethod
    def from_dict(cls, d: dict) -> "Watermark":
        return cls(delay_ms=int(d["delay_ms"]), max_event_time_ms=d.get("max_event_time_ms"))
