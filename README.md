# cdc-to-lakehouse

**Keep a lakehouse copy of a Postgres database up to date, change by change, and stay correct when events arrive late, twice or out of order.**

[![CI](https://github.com/piyusht007/cdc-to-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/piyusht007/cdc-to-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%E2%80%933.12-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

> **All data here is synthetic.** A made-up shop with three customers (`@example.com` emails) and a handful of orders. The tests and CI run fully offline: **no Docker, no Java, no cloud account**.

---

## What is this?

*Change data capture* (CDC) means: instead of copying a whole database every night, you stream **every single insert, update and delete** as it happens and replay it into another store. Here the other store is a **lakehouse**: open [Delta Lake](https://delta.io) tables that Spark, SQL engines and BI tools can query.

The happy path is easy. The hard part is the boring corners, and that is what this project is about:

| What goes wrong in real life | What this pipeline does |
|---|---|
| A retry re-sends yesterday's update *after* today's | Every change carries its position in the Postgres log (**LSN**). A row is only overwritten by a **newer** LSN, so old events become no-ops |
| A delete overtakes the insert or update it removes | Deletes are **soft deletes** that remember their LSN, so a stale event can never bring the row back |
| The job crashes halfway through writing | Kafka offsets are **checkpointed** and every Delta commit is tagged with the batch number, so a re-run is **skipped, not doubled** |
| Someone adds a column on a Friday | New columns flow through; Delta **merges the schema** automatically |
| One broken message | It goes to a **dead-letter table**; the stream keeps running |
| "Please replay last Tuesday" | Start a new run from an offset or timestamp. Because of the LSN rule, replaying is **always safe** |

## The big picture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/big-picture-dark.svg">
  <img src="docs/diagrams/big-picture.svg" alt="Postgres writes every change to its write-ahead log; Debezium on Kafka Connect turns each change into a JSON event on a Kafka topic; Spark Structured Streaming cleans each micro-batch and applies it with one Delta Lake MERGE per table. A local simulation replays recorded events through the same merge rules with delta-rs, without Docker or Java." width="100%">
</picture>

1. **Postgres 16** is the source database (`orders`, `customers`). With `wal_level=logical` its write-ahead log records every row change.
2. **Debezium** (running inside **Kafka Connect**) reads that log through a replication slot and publishes one JSON event per changed row. Each event has the row *before* and *after*, the operation (`c`/`u`/`d`/`r`) and the **LSN**.
3. **Kafka** (KRaft mode, no ZooKeeper) stores those events, one topic per table, keyed by primary key. Kafka is *at-least-once*: the same event can show up again later.
4. **Spark Structured Streaming** ([`spark/cdc_stream.py`](spark/cdc_stream.py)) reads the topics in micro-batches, drops duplicates within an event-time **watermark**, and keeps only the newest change per key.
5. **Delta Lake** gets one `MERGE` per table per batch. Readers query `WHERE NOT _is_deleted`.

The same rules also live in a small **pure-Python package** ([`src/cdc_lakehouse`](src/cdc_lakehouse)) that writes real Delta tables with [delta-rs](https://github.com/delta-io/delta-rs). That is what the 46 tests and CI exercise, using recorded Debezium events.

## Out of order? Still correct.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/merge-rules-dark.svg">
  <img src="docs/diagrams/merge-rules.svg" alt="Order 103 receives insert (LSN 2000), update to PAID (2600), update to SHIPPED (3000) and then a re-delivered old PAID event (2600), which is skipped because 2600 is not newer than 3000; the row stays SHIPPED. Order 102 is inserted, updated, deleted at LSN 2800, then a late update at LSN 2150 arrives and is skipped; the row stays deleted." width="100%">
</picture>

These are the real events from [`tests/fixtures/topic_dump.jsonl`](tests/fixtures/topic_dump.jsonl). The whole contract fits in a table (see [`merge.py`](src/cdc_lakehouse/merge.py)):

| Situation | Rule |
|---|---|
| Several changes to one key in a micro-batch | keep the one with the highest `(source.lsn, source.ts_ms)` |
| Key not in target | insert (a delete inserts a *tombstone row* with `_is_deleted = true`) |
| Key in target and `event.lsn > target._lsn` | overwrite the row (delete ⇒ `_is_deleted = true`) |
| Otherwise | stale or duplicate ⇒ **no-op** |
| Batch id already committed for this `app_id` | whole batch is a **no-op** (Delta app transaction) |

Target tables carry `_lsn`, `_source_ts_ms`, `_op` and `_is_deleted`. Why soft deletes? See [DESIGN.md](docs/DESIGN.md#3-why-soft-deletes).

## Crashes and replays

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/exactly-once-dark.svg">
  <img src="docs/diagrams/exactly-once.svg" alt="Each micro-batch saves its Kafka offset range to the checkpoint, reads Kafka, cleans up, runs a Delta MERGE tagged with txnAppId and txnVersion, then marks the batch done. If it crashes before marking done, the re-run finds the txnVersion already in the Delta log and skips the MERGE. A replay from offset 0 with a new app id applies only the late order 104 and treats 12 other events as no-ops." width="100%">
</picture>

- **Crash safety:** Spark writes the batch's offset range *before* processing it. The Delta commit is tagged with `txnAppId` / `txnVersion`, so if the job dies between the commit and the checkpoint, the re-run sees the batch is already in the log and skips it.
- **Replay:** start a new `--app-id` from an earlier offset or timestamp. Thanks to the LSN rule, events already applied are no-ops and only genuinely missing changes land. Here that is the late order 104; the other late event, an old update to the already-deleted order 102, is correctly ignored. The step-by-step runbook is in [REPLAY.md](docs/REPLAY.md).

## Quickstart

### A. Local simulation (no Docker, no Java)

Requires Python 3.10+.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
pip install -r requirements-dev.txt
pip install -e .

# Process the recorded Debezium topic dump into Delta tables under ./_lake
python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake
```

Output (abridged):

```text
batch 0: records=5 tombstones=0 late=0 dlq=0 ... merge={"customers": {"inserted": 2, ...}, "orders": {"inserted": 3, ...}}
batch 1: records=5 ... merge={... "orders": {"inserted": 0, "updated": 1, "deleted": 1, "skipped_stale": 0, "collapsed_in_batch": 1}}
batch 2: records=5 tombstones=1 late=0 dlq=1 ... merge={"orders": {"inserted": 0, "updated": 2, ..., "collapsed_in_batch": 1}}
batch 3: records=2 tombstones=0 late=2 dlq=0 ... merge={}

== orders (2 live rows) ==
id   customer_id  status     amount  ...  _lsn  _op  _is_deleted
101  1            CANCELLED  49.90   ...  3200  u    False
103  3            SHIPPED    120.00  ...  3000  u    False

== customers (3 live rows) ==
id  name       email                 country  ...  loyalty_tier
1   Asha Rao   asha.rao@example.com  IN       ...  gold
...
quarantined late events: 2  dead letters: 1
```

The fixture deliberately contains a snapshot, inserts, updates, a delete + tombstone,
a **duplicate out-of-order re-delivery**, a **poison-pill** record, a **schema change**
(`loyalty_tier` added), and two events that arrive **after the watermark**. Run the
command again and nothing happens (checkpoint). Then replay to recover the late events:

```bash
python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake \
  --app-id replay-1 --checkpoint _lake/_checkpoints/replay-1.json \
  --starting-offset 0 --watermark-delay-ms 86400000
# -> order 104 (late insert) appears; deleted order 102 stays deleted; nothing else changes
```

Inspect the tables with any Delta reader, e.g. `python -c "from deltalake import DeltaTable; print(DeltaTable('_lake/orders').to_pandas())"` (needs `pandas`).

### B. Full stack with Docker

Requires Docker Compose v2 and, for the Spark job, Java 11/17 + `pip install -r requirements-spark.txt`.

```bash
docker compose up -d                       # postgres, kafka (KRaft), connect, register-connector
docker compose logs register-connector     # expect HTTP_201 (or HTTP_409 if already registered)
curl -s localhost:8083/connectors/shop-postgres-cdc/status

pip install -r requirements-docker.txt
python scripts/mutator.py --ops 200 --rate 10          # random inserts / updates / deletes

spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.1 \
  spark/cdc_stream.py --bootstrap localhost:9092 --lake ./_lake --app-id main

# in another terminal: schema drift and a hot-key update storm
python scripts/mutator.py --add-column
python scripts/mutator.py --burst-updates 3 --count 50
```

Optional Kafka UI: `docker compose --profile ui up -d` → <http://localhost:8080>.

Record a live topic for the local path (uses [kcat](https://github.com/edenhill/kcat); its `-J` output is read directly):

```bash
kcat -C -b localhost:9092 -t shop.public.orders -J -e > my_dump.jsonl
python -m cdc_lakehouse.simulate --input my_dump.jsonl --out _lake_local
```

Tear down with `docker compose down -v` (drops the replication slot together with the database).

## Configuration

**Spark job** (`spark/cdc_stream.py --help`)

| Flag | Default | Meaning |
|---|---|---|
| `--bootstrap` | `localhost:9092` | Kafka bootstrap servers |
| `--topic-pattern` | `shop\.public\..*` | topics to subscribe to (one Delta table per topic suffix) |
| `--lake` | `./_lake` | root path of Delta tables, DLQ and checkpoints |
| `--app-id` | `main` | Delta `txnAppId` **and** checkpoint directory name (`_checkpoints/<app-id>`) |
| `--starting-offsets` | `earliest` | `earliest`, `latest` or Kafka JSON offsets — **only for a new app-id** |
| `--starting-timestamp` | – | epoch ms; overrides `--starting-offsets` — **only for a new app-id** |
| `--watermark` | `10 minutes` | allowed lateness on `source.ts_ms` |
| `--max-offsets-per-trigger` | `10000` | back-pressure per micro-batch |
| `--trigger` / `--available-now` | `10 seconds` | continuous micro-batches or drain-and-stop |

Primary keys per table are declared in `TABLE_KEYS` in the job (and `DEFAULT_TABLES` in the simulator).

**Local simulator** (`python -m cdc_lakehouse.simulate --help`): `--input`, `--out`, `--checkpoint`,
`--app-id`, `--batch-size`, `--watermark-delay-ms`, `--starting-offset`, `--starting-timestamp-ms`.

**Debezium connector** ([`connect/register-postgres.json`](connect/register-postgres.json)) notable settings:
`plugin.name=pgoutput`, `snapshot.mode=initial`, `tombstones.on.delete=true`,
`decimal.handling.mode=string` (no float rounding of `NUMERIC`), `time.precision.mode=connect`,
JSON converters without embedded schemas (the parser also accepts `schemas.enable=true`).

## Guarantees

| Property | Guarantee | Mechanism | Verified by |
|---|---|---|---|
| Delivery into Delta | **Effectively exactly-once** per committed batch | checkpointed Kafka offsets + `foreachBatch` + Delta `txnAppId`/`txnVersion` | `test_crash_between_sink_commit_and_checkpoint_is_harmless`, `test_same_batch_id_is_skipped_by_transaction_version` |
| Duplicates / re-deliveries | Idempotent | `dropDuplicatesWithinWatermark(topic,key,lsn)` + LSN guard | `test_duplicate_replay_is_idempotent` |
| Ordering | **Last-writer-wins by source LSN**, independent of arrival order | in-batch `row_number` by LSN + `s._lsn > t._lsn` | `test_out_of_order_*`, random-history property test |
| Deletes | Never resurrected by stale events | soft-delete tombstone rows keep `_lsn` | `test_stale_insert_cannot_resurrect_deleted_row` |
| Late data | Events older than the watermark are **not applied** by the live query; recoverable by replay | watermark on `source.ts_ms`; replay with new app-id | `test_replay_from_offset_with_new_app_id_recovers_quarantined_events` |
| Poison pills | Do not stop the stream | routed to dead-letter table | `test_end_to_end_fixture` |
| Schema drift | **Additive** columns flow through; dropped columns become `NULL` | per-batch JSON schema inference + Delta schema auto-merge | `test_schema_drift_new_and_missing_columns` |
| Not guaranteed | Cross-table transactional consistency; type changes (e.g. `INT → TEXT`); `TRUNCATE` | see [DESIGN.md](docs/DESIGN.md#7-non-goals--known-limits) | – |

## Repository layout

```text
cdc-to-lakehouse/
├── docker-compose.yml          # Postgres (logical) + Kafka KRaft + Kafka Connect/Debezium + registration
├── connect/register-postgres.json
├── postgres/init.sql           # tables, REPLICA IDENTITY FULL, publication, seed rows
├── scripts/mutator.py          # random inserts/updates/deletes, schema drift, hot-key bursts
├── spark/cdc_stream.py         # the Structured Streaming job
├── src/cdc_lakehouse/
│   ├── envelope.py             # Debezium envelope -> ChangeEvent (schema/schemaless, tombstones)
│   ├── ordering.py             # LSN dedupe + Spark-style watermark
│   ├── merge.py                # merge contract + in-memory reference table
│   ├── delta_sink.py           # same contract on Delta via delta-rs MERGE + app transactions
│   ├── pipeline.py             # micro-batch engine, checkpoint, DLQ, quarantine, replay
│   └── simulate.py             # CLI for the local simulation
├── tests/                      # pytest + recorded Debezium fixtures
└── docs/
    ├── DESIGN.md               # exactly-once reasoning and trade-offs
    ├── REPLAY.md               # replay & recovery runbook
    └── diagrams/               # README diagrams (light + dark SVG) and their generator
```

## Testing

```bash
ruff check . && ruff format --check .
pytest
```

The suite (46 tests) covers envelope parsing (schema-wrapped, schemaless, tombstones,
malformed input), insert/update/delete, out-of-order events within and across batches,
duplicate replays, tombstone protection, batch-level idempotency, late events beyond the
watermark, schema drift, checkpoint resume, crash-before-checkpoint, replay by offset and
by timestamp — each merge test runs against both the in-memory reference and Delta (delta-rs),
plus a randomized equivalence test (shuffled + duplicated histories vs. an ordered oracle).

CI runs the same on GitHub Actions for Python 3.10, 3.11 and 3.12 on Linux (plus 3.12 on Windows),
then runs the local simulation and the replay end to end, and checks that the diagrams match
their generator (`python docs/diagrams/build_svgs.py`). No Docker, Java or cloud credentials are needed.

## Roadmap

- [ ] Integration test job in CI: `docker compose up` + Spark `--available-now` + assertions on Delta
- [ ] Transaction-aware batching using Debezium's `transaction` metadata topic (cross-table consistency)
- [ ] Avro / Schema Registry variant with explicit compatibility rules for type changes
- [ ] Tombstone retention job (`DELETE WHERE _is_deleted AND _source_ts_ms < now - retention` + `VACUUM`)
- [ ] Late-event side output in Spark (separate query comparing against the main query's watermark)
- [ ] Liquid clustering / Z-order on primary keys to cut MERGE file rewrites
- [ ] Change Data Feed on the Delta tables for downstream incremental consumers
- [ ] Metrics: lag (Kafka end offset − committed), `numRowsDroppedByWatermark`, stale-skip ratio

## Further reading

- [docs/DESIGN.md](docs/DESIGN.md) — why this is exactly-once *enough*, and what it costs
- [docs/REPLAY.md](docs/REPLAY.md) — replay from offset/timestamp, recovering late data, slot and checkpoint recovery
- Debezium PostgreSQL connector docs, Spark Structured Streaming + Kafka integration guide, Delta Lake docs on idempotent writes

## License

[MIT](LICENSE) © 2026 Piyush Tiwari
