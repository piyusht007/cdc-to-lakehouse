import random

import pytest
from conftest import envelope

from cdc_lakehouse.delta_sink import DeltaSink
from cdc_lakehouse.envelope import parse_envelope
from cdc_lakehouse.merge import MemoryTable


def ev(op, id_, lsn, ts=None, **kw):
    return parse_envelope(envelope(op, id_, lsn, lsn if ts is None else ts, **kw))


@pytest.fixture(params=["memory", "delta"])
def sink(request, tmp_path):
    if request.param == "memory":
        return MemoryTable(("id",))
    return DeltaSink(tmp_path / "orders", ("id",))


def live(sink):
    return {r["id"]: r["status"] for r in sink.current_rows()}


def test_insert_update_delete(sink):
    sink.merge([ev("c", 1, 10), ev("c", 2, 11)])
    assert live(sink) == {1: "s10", 2: "s11"}
    sink.merge([ev("u", 1, 20)])
    assert live(sink) == {1: "s20", 2: "s11"}
    sink.merge([ev("d", 2, 30)])
    assert live(sink) == {1: "s20"}
    tomb = [r for r in sink.all_rows() if r["id"] == 2][0]
    assert tomb["_is_deleted"] is True and tomb["_lsn"] == 30 and tomb["_op"] == "d"


def test_out_of_order_across_batches_keeps_newest(sink):
    sink.merge([ev("c", 1, 10)])
    sink.merge([ev("u", 1, 30)])
    stats = sink.merge([ev("u", 1, 20)])  # arrives late, older LSN
    assert live(sink) == {1: "s30"}
    assert stats.skipped_stale == 1


def test_out_of_order_within_batch_keeps_newest(sink):
    sink.merge([ev("u", 1, 30), ev("c", 1, 10), ev("u", 1, 20)])
    assert live(sink) == {1: "s30"}


def test_stale_insert_cannot_resurrect_deleted_row(sink):
    sink.merge([ev("c", 1, 10)])
    sink.merge([ev("d", 1, 20)])
    sink.merge([ev("c", 1, 10)])  # at-least-once redelivery of the original insert
    assert live(sink) == {}


def test_delete_for_unknown_key_leaves_tombstone_that_blocks_older_insert(sink):
    sink.merge([ev("d", 5, 50)])
    sink.merge([ev("c", 5, 40)])
    assert live(sink) == {}
    sink.merge([ev("c", 5, 60)])  # genuinely re-created later
    assert live(sink) == {5: "s60"}


def test_duplicate_replay_is_idempotent(sink):
    batch = [ev("c", 1, 10), ev("u", 1, 20), ev("c", 2, 11), ev("d", 2, 25)]
    sink.merge(batch)
    before = sink.all_rows()
    stats = sink.merge(batch)
    assert sink.all_rows() == before
    assert stats.inserted == stats.updated == 0


def test_same_batch_id_is_skipped_by_transaction_version(sink):
    sink.merge([ev("c", 1, 10)], batch_id=0)
    stats = sink.merge([ev("u", 1, 99)], batch_id=0)  # retry of an already committed batch id
    assert stats.skipped_stale == 1
    assert live(sink) == {1: "s10"}
    assert sink.committed_batch_id() == 0
    sink.merge([ev("u", 1, 20)], batch_id=1)
    assert live(sink) == {1: "s20"}


def test_schema_drift_new_and_missing_columns(sink):
    sink.merge([ev("c", 1, 10, after={"id": 1, "status": "a", "note": "x"})])
    sink.merge([ev("c", 2, 11, after={"id": 2, "status": "b", "note": "y", "tier": "gold"})])
    sink.merge([ev("u", 1, 12, after={"id": 1, "status": "c"})])  # column "note" dropped upstream
    rows = {r["id"]: r for r in sink.all_rows()}
    assert rows[2]["tier"] == "gold"
    assert rows[1]["tier"] is None
    assert rows[1]["note"] is None and rows[1]["status"] == "c"


def test_delta_sink_matches_reference_on_random_histories(tmp_path):
    rng = random.Random(7)
    for trial in range(5):
        history, lsn = [], 0
        for _ in range(40):
            lsn += 1
            op = rng.choice("cud")
            history.append(ev(op, rng.randint(1, 6), lsn))
        delivered = history + rng.sample(history, 10)  # duplicates
        rng.shuffle(delivered)  # out of order
        batches = [delivered[i : i + 7] for i in range(0, len(delivered), 7)]

        mem = MemoryTable(("id",))
        delta = DeltaSink(tmp_path / f"t{trial}", ("id",))
        for b in batches:
            mem.merge(b)
            delta.merge(b)

        ordered = MemoryTable(("id",))
        ordered.merge(history)  # oracle: same events, perfectly ordered, once
        assert live(delta) == live(mem) == live(ordered)
        assert [r["_lsn"] for r in delta.all_rows()] == [r["_lsn"] for r in ordered.all_rows()]
