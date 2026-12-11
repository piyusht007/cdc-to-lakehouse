import json
from pathlib import Path

import pytest

from cdc_lakehouse.pipeline import read_topic_dump

FIXTURES = Path(__file__).parent / "fixtures"
TOPIC_DUMP = FIXTURES / "topic_dump.jsonl"
TABLES = {"orders": ("id",), "customers": ("id",)}


@pytest.fixture
def records():
    return read_topic_dump(TOPIC_DUMP)


@pytest.fixture
def schema_wrapped():
    return json.loads((FIXTURES / "orders_update_with_schema.json").read_text(encoding="utf-8"))


def envelope(op, id_, lsn, ts, after=None, before=None, table="orders", snapshot="false"):
    """Build a minimal Debezium envelope for hand-written scenarios."""
    if after is None and op != "d":
        after = {"id": id_, "status": f"s{lsn}"}
    if before is None and op == "d":
        before = {"id": id_, "status": "gone"}
    return {
        "before": before,
        "after": after,
        "op": op,
        "source": {"table": table, "lsn": lsn, "ts_ms": ts, "snapshot": snapshot, "txId": lsn},
        "ts_ms": ts,
    }
