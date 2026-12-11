"""Parse Debezium change-event envelopes into a normalized :class:`ChangeEvent`.

Debezium emits one Kafka record per row change. The value is an *envelope*::

    {"before": {...} | null, "after": {...} | null,
     "source": {"lsn": 123, "ts_ms": 1700000000000, "table": "orders", ...},
     "op": "c" | "u" | "d" | "r", "ts_ms": 1700000000123}

When the JSON converter runs with ``schemas.enable=true`` the envelope is wrapped
as ``{"schema": {...}, "payload": <envelope>}``. A delete is followed by a
*tombstone* (Kafka value ``null``) used only for log compaction.

This module is pure Python so the exact same rules can be unit-tested without a
JVM and reused by the Spark job (which mirrors them in SQL expressions).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

SUPPORTED_OPS = frozenset({"c", "u", "d", "r"})
OP_NAMES = {"c": "insert", "u": "update", "d": "delete", "r": "snapshot"}


class EnvelopeError(ValueError):
    """Raised when a record is not a valid, supported Debezium envelope."""


@dataclass(frozen=True)
class ChangeEvent:
    """A normalized row-level change."""

    table: str
    op: str
    key: tuple[Any, ...]
    before: dict[str, Any] | None
    after: dict[str, Any] | None
    lsn: int
    source_ts_ms: int
    tx_id: int | None = None
    snapshot: bool = False
    kafka_offset: int | None = None
    kafka_partition: int | None = None
    extra: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)

    @property
    def is_delete(self) -> bool:
        return self.op == "d"

    @property
    def row(self) -> dict[str, Any]:
        """Best available row image: ``after`` for upserts, ``before`` for deletes."""
        image = self.before if self.is_delete else self.after
        return dict(image or {})

    @property
    def order_key(self) -> tuple[int, int]:
        """Total order for changes of the same key: source LSN, then commit time."""
        return (self.lsn, self.source_ts_ms)


def _load(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError as exc:
            raise EnvelopeError(f"value is not valid JSON: {exc}") from exc
    return value


def _unwrap(doc: Any) -> Any:
    """Strip the JsonConverter ``{"schema":..., "payload":...}`` wrapper if present."""
    if isinstance(doc, Mapping) and "payload" in doc and "schema" in doc:
        return doc["payload"]
    return doc


def _to_int(value: Any, name: str) -> int:
    if value is None:
        raise EnvelopeError(f"missing required field source.{name}")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise EnvelopeError(f"source.{name} is not an integer: {value!r}") from exc


def parse_envelope(
    value: Any,
    *,
    key: Any = None,
    key_fields: Sequence[str] = ("id",),
    kafka_offset: int | None = None,
    kafka_partition: int | None = None,
) -> ChangeEvent | None:
    """Parse one Kafka record value. Returns ``None`` for tombstones.

    ``key`` is the (optional) Kafka record key; when absent, the primary key is
    taken from the row image using ``key_fields``.
    """
    if value is None:
        return None
    doc = _unwrap(_load(value))
    if doc is None:
        return None
    if not isinstance(doc, Mapping):
        raise EnvelopeError(f"envelope must be an object, got {type(doc).__name__}")

    op = doc.get("op")
    if op not in SUPPORTED_OPS:
        raise EnvelopeError(f"unsupported op {op!r}")

    source = doc.get("source")
    if not isinstance(source, Mapping):
        raise EnvelopeError("missing source block")

    before = doc.get("before")
    after = doc.get("after")
    if op == "d" and not before:
        raise EnvelopeError("delete without before image (set REPLICA IDENTITY FULL or key-only)")
    if op != "d" and not after:
        raise EnvelopeError(f"op {op!r} without after image")

    image = before if op == "d" else after
    key_doc = _unwrap(_load(key)) if key is not None else None
    if isinstance(key_doc, Mapping) and key_doc:
        missing = [f for f in key_fields if f not in key_doc]
        src = image if missing else key_doc
    else:
        src = image
    try:
        pk = tuple(src[f] for f in key_fields)
    except KeyError as exc:
        raise EnvelopeError(f"key field {exc.args[0]!r} not found") from exc

    tx_id = source.get("txId")
    return ChangeEvent(
        table=str(source.get("table") or ""),
        op=op,
        key=pk,
        before=dict(before) if before else None,
        after=dict(after) if after else None,
        lsn=_to_int(source.get("lsn"), "lsn"),
        source_ts_ms=_to_int(source.get("ts_ms"), "ts_ms"),
        tx_id=int(tx_id) if tx_id is not None else None,
        snapshot=str(source.get("snapshot", "false")).lower() not in ("false", "none", ""),
        kafka_offset=kafka_offset,
        kafka_partition=kafka_partition,
    )
