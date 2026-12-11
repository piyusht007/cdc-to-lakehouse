import shutil

import pytest
from conftest import TABLES

from cdc_lakehouse.pipeline import LocalPipeline, delta_sink_factory, memory_sink_factory
from cdc_lakehouse.simulate import main as simulate_main

T = 1793990400000
EXPECTED_ORDERS = {101: "CANCELLED", 103: "SHIPPED"}


def orders(pipe):
    return {r["id"]: r["status"] for r in pipe.sinks["orders"].current_rows()}


def make(tmp_path, *, app_id="main", checkpoint="main.json", delay=60_000):
    return LocalPipeline(
        TABLES,
        delta_sink_factory(tmp_path / "lake", app_id=app_id),
        checkpoint_path=tmp_path / "chk" / checkpoint,
        watermark_delay_ms=delay,
        max_records_per_batch=5,
    )


@pytest.mark.parametrize("factory", ["memory", "delta"])
def test_end_to_end_fixture(records, tmp_path, factory):
    sf = memory_sink_factory() if factory == "memory" else delta_sink_factory(tmp_path / "lake")
    pipe = LocalPipeline(TABLES, sf, watermark_delay_ms=60_000, max_records_per_batch=5)
    results = pipe.run(records)

    assert len(results) == 4
    assert orders(pipe) == EXPECTED_ORDERS  # 102 deleted, 104 too late
    customers = {r["id"]: r for r in pipe.sinks["customers"].current_rows()}
    assert set(customers) == {1, 2, 3}
    assert customers[1]["email"] == "asha.rao@example.com"
    assert customers[1]["loyalty_tier"] == "gold"  # schema drift: column added upstream
    assert customers[2]["loyalty_tier"] is None

    assert sum(r.tombstones for r in results) == 1
    assert [d["record"]["offset"] for d in pipe.dead_letters] == [4]
    assert sorted(e.key for e in pipe.quarantine) == [(102,), (104,)]
    # the re-delivered PAID update (same LSN) shares a batch with SHIPPED: collapsed by LSN
    assert results[2].stats["orders"].collapsed_in_batch == 1


def test_resume_from_checkpoint_equals_single_run(records, tmp_path):
    first = [r for r in records if r.timestamp < T + 330_000]
    a = make(tmp_path)
    a.run(first)
    b = make(tmp_path)
    assert b.resumed
    results = b.run(records)
    assert [r.batch_id for r in results] == [3]
    assert orders(b) == EXPECTED_ORDERS


def test_crash_between_sink_commit_and_checkpoint_is_harmless(records, tmp_path):
    first = [r for r in records if r.timestamp < T + 330_000]
    make(tmp_path).run(first)
    chk = tmp_path / "chk" / "main.json"
    shutil.copy(chk, tmp_path / "saved.json")

    make(tmp_path).run(records)  # batch 3 commits to Delta and checkpoint
    version_after = make(tmp_path).sinks["orders"].committed_batch_id()

    shutil.copy(tmp_path / "saved.json", chk)  # pretend the checkpoint commit was lost
    redo = make(tmp_path)
    results = redo.run(records)
    assert [r.batch_id for r in results] == [3]  # same batch id re-executed ...
    assert redo.sinks["orders"].committed_batch_id() == version_after  # ... but not re-applied
    assert orders(redo) == EXPECTED_ORDERS


def test_replay_from_offset_with_new_app_id_recovers_quarantined_events(records, tmp_path):
    make(tmp_path).run(records)
    replay = make(tmp_path, app_id="replay-1", checkpoint="replay-1.json", delay=24 * 3600 * 1000)
    assert not replay.resumed
    replay.run(records, starting_offsets={r.tp: 0 for r in records})
    assert replay.quarantine == []
    assert orders(replay) == {**EXPECTED_ORDERS, 104: "NEW"}  # late insert recovered, 102 still deleted


def test_replay_from_timestamp(records, tmp_path):
    make(tmp_path).run(records)
    replay = make(tmp_path, app_id="replay-ts", checkpoint="ts.json")
    results = replay.run(records, starting_timestamp_ms=T + 300_000)
    assert sum(r.records for r in results) == 6
    # first batch of a new query has no watermark yet, so the late insert is applied
    assert orders(replay) == {**EXPECTED_ORDERS, 104: "NEW"}
    assert [e.key for e in replay.quarantine] == [(102,)]


def test_checkpoint_wins_over_starting_position(records, tmp_path):
    make(tmp_path).run(records)
    resumed = make(tmp_path)
    assert resumed.run(records, starting_offsets={r.tp: 0 for r in records}) == []


def test_cli_simulation(tmp_path, capsys):
    from conftest import TOPIC_DUMP

    out = tmp_path / "lake"
    assert simulate_main(["--input", str(TOPIC_DUMP), "--out", str(out)]) == 0
    text = capsys.readouterr().out
    assert "batch 3:" in text and "SHIPPED" in text
    assert (out / "orders" / "_delta_log").is_dir()
    assert simulate_main(["--input", str(TOPIC_DUMP), "--out", str(out)]) == 0
    assert "nothing to do" in capsys.readouterr().out
