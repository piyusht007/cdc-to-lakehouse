"""Run the local simulation: topic dump -> micro-batches -> Delta tables (delta-rs).

Examples::

    python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake
    # resume (no-op if everything was consumed)
    python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake
    # replay from offset 0 into the same tables with a fresh checkpoint + app id
    python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake \
        --checkpoint _lake/_checkpoints/replay-1.json --app-id replay-1 --starting-offset 0
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from cdc_lakehouse.pipeline import LocalPipeline, delta_sink_factory, read_topic_dump

DEFAULT_TABLES = {"orders": ("id",), "customers": ("id",)}


def _print_table(name: str, rows: list[dict]) -> None:
    print(f"\n== {name} ({len(rows)} live rows) ==")
    if not rows:
        return
    cols = list(rows[0])
    widths = {c: max(len(c), *(len(str(r.get(c))) for r in rows)) for c in cols}
    print("  ".join(c.ljust(widths[c]) for c in cols))
    for r in rows:
        print("  ".join(str(r.get(c)).ljust(widths[c]) for c in cols))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="JSONL topic dump")
    p.add_argument("--out", required=True, help="lakehouse root directory")
    p.add_argument("--checkpoint", help="checkpoint file (default: <out>/_checkpoints/main.json)")
    p.add_argument("--app-id", default="cdc-to-lakehouse", help="Delta txnAppId for idempotent commits")
    p.add_argument("--batch-size", type=int, default=5, help="records per micro-batch")
    p.add_argument("--watermark-delay-ms", type=int, default=60_000)
    g = p.add_mutually_exclusive_group()
    g.add_argument("--starting-offset", type=int, help="replay all partitions from this offset")
    g.add_argument("--starting-timestamp-ms", type=int, help="replay from this Kafka timestamp")
    args = p.parse_args(argv)

    out = Path(args.out)
    checkpoint = Path(args.checkpoint) if args.checkpoint else out / "_checkpoints" / "main.json"
    records = read_topic_dump(args.input)
    starting = None
    if args.starting_offset is not None:
        starting = {r.tp: args.starting_offset for r in records}

    pipe = LocalPipeline(
        DEFAULT_TABLES,
        delta_sink_factory(out, app_id=args.app_id),
        checkpoint_path=checkpoint,
        watermark_delay_ms=args.watermark_delay_ms,
        max_records_per_batch=args.batch_size,
    )
    if pipe.resumed and (starting or args.starting_timestamp_ms is not None):
        print("note: checkpoint exists, starting position ignored (same as Spark)", file=sys.stderr)

    results = pipe.run(records, starting, args.starting_timestamp_ms)
    for r in results:
        merged = {t: vars(s) for t, s in r.stats.items()}
        print(
            f"batch {r.batch_id}: records={r.records} tombstones={r.tombstones} "
            f"late={len(r.late)} dlq={len(r.dead_letters)} watermark_ms={r.watermark_ms} "
            f"merge={json.dumps(merged)}"
        )
    if not results:
        print("nothing to do: checkpoint is up to date")

    for name, sink in pipe.sinks.items():
        _print_table(name, sink.current_rows())

    side = out / "_side_outputs"
    side.mkdir(parents=True, exist_ok=True)
    with open(side / "quarantine.jsonl", "a", encoding="utf-8") as fh:
        for ev in pipe.quarantine:
            fh.write(
                json.dumps(
                    {
                        "table": ev.table,
                        "key": ev.key,
                        "op": ev.op,
                        "lsn": ev.lsn,
                        "source_ts_ms": ev.source_ts_ms,
                        "offset": ev.kafka_offset,
                    }
                )
                + "\n"
            )
    with open(side / "dead_letters.jsonl", "a", encoding="utf-8") as fh:
        for d in pipe.dead_letters:
            fh.write(json.dumps(d, default=str) + "\n")
    print(f"\nquarantined late events: {len(pipe.quarantine)}  dead letters: {len(pipe.dead_letters)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
