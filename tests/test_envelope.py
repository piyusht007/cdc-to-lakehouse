import json

import pytest
from conftest import envelope

from cdc_lakehouse.envelope import EnvelopeError, parse_envelope


def test_parses_schema_wrapped_envelope(schema_wrapped):
    ev = parse_envelope(schema_wrapped)
    assert ev.op == "u"
    assert ev.table == "orders"
    assert ev.key == (103,)
    assert ev.lsn == 2600
    assert ev.row["status"] == "PAID"
    assert ev.before["status"] == "NEW"


def test_parses_schemaless_envelope_from_bytes_and_uses_kafka_key(records):
    rec = next(r for r in records if r.topic.endswith("orders") and r.offset == 1 and r.partition == 0)
    raw = json.dumps(rec.value).encode()
    ev = parse_envelope(raw, key=json.dumps(rec.key), kafka_offset=rec.offset)
    assert (ev.op, ev.key, ev.kafka_offset) == ("c", (103,), 1)
    assert ev.after["amount"] == "120.00"  # decimal.handling.mode=string


def test_snapshot_flag(records):
    snap = parse_envelope(records[0].value)
    assert snap.op == "r" and snap.snapshot is True
    live = parse_envelope(envelope("c", 1, 10, 1))
    assert live.snapshot is False


def test_delete_uses_before_image():
    ev = parse_envelope(envelope("d", 7, 99, 1))
    assert ev.is_delete
    assert ev.key == (7,)
    assert ev.row == {"id": 7, "status": "gone"}


def test_tombstone_returns_none():
    assert parse_envelope(None) is None
    assert parse_envelope({"schema": None, "payload": None}) is None


def test_composite_key_from_row_when_kafka_key_missing():
    doc = envelope("c", 1, 5, 1, after={"tenant": "a", "id": 1, "v": 1})
    ev = parse_envelope(doc, key_fields=("tenant", "id"))
    assert ev.key == ("a", 1)


@pytest.mark.parametrize(
    "doc, msg",
    [
        ("{not json", "not valid JSON"),
        ([1, 2], "must be an object"),
        ({"op": "t", "source": {}}, "unsupported op"),
        ({"op": "c", "after": {"id": 1}}, "missing source"),
        ({"op": "c", "after": None, "source": {"lsn": 1, "ts_ms": 1}}, "without after"),
        ({"op": "d", "before": None, "source": {"lsn": 1, "ts_ms": 1}}, "without before"),
        ({"op": "c", "after": {"id": 1}, "source": {"ts_ms": 1}}, "source.lsn"),
        ({"op": "c", "after": {"x": 1}, "source": {"lsn": 1, "ts_ms": 1}}, "key field"),
    ],
)
def test_invalid_envelopes_raise(doc, msg):
    with pytest.raises(EnvelopeError, match=msg):
        parse_envelope(doc)


def test_unknown_envelope_fields_are_tolerated():
    doc = envelope("c", 1, 5, 1)
    doc["transaction"] = {"id": "571:53195832", "total_order": 1}
    doc["source"]["new_debezium_field"] = "x"
    assert parse_envelope(doc).key == (1,)
