from conftest import envelope

from cdc_lakehouse.envelope import parse_envelope
from cdc_lakehouse.ordering import Watermark, dedupe_latest


def ev(op, id_, lsn, ts, **kw):
    return parse_envelope(envelope(op, id_, lsn, ts, **kw))


def test_dedupe_keeps_highest_lsn_regardless_of_arrival_order():
    batch = [ev("u", 1, 30, 3), ev("c", 1, 10, 1), ev("u", 1, 20, 2), ev("c", 2, 15, 1)]
    latest = dedupe_latest(batch)
    assert {k: e.lsn for k, e in latest.items()} == {("orders", (1,)): 30, ("orders", (2,)): 15}


def test_dedupe_separates_tables_with_same_key():
    batch = [ev("c", 1, 10, 1), ev("c", 1, 11, 1, table="customers")]
    assert len(dedupe_latest(batch)) == 2


def test_watermark_has_no_effect_before_first_batch():
    wm = Watermark(delay_ms=100)
    on_time, late = wm.split([ev("c", 1, 1, 0)])
    assert len(on_time) == 1 and late == []


def test_watermark_marks_events_older_than_max_minus_delay_as_late():
    wm = Watermark(delay_ms=100)
    wm.advance([ev("c", 1, 1, 1_000)])
    assert wm.value_ms == 900
    on_time, late = wm.split([ev("u", 2, 2, 950), ev("u", 3, 3, 899), ev("u", 4, 4, 900)])
    assert [e.key for e in on_time] == [(2,), (4,)]
    assert [e.key for e in late] == [(3,)]


def test_watermark_never_moves_backwards_and_round_trips():
    wm = Watermark(delay_ms=10)
    wm.advance([ev("c", 1, 1, 500)])
    wm.advance([ev("c", 1, 1, 100)])
    assert wm.max_event_time_ms == 500
    assert Watermark.from_dict(wm.to_dict()) == wm


def test_snapshot_rows_are_never_late():
    wm = Watermark(delay_ms=0, max_event_time_ms=10_000)
    on_time, late = wm.split([ev("r", 1, 1, 1, snapshot="true")])
    assert len(on_time) == 1 and not late
