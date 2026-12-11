# Design: exactly-once reasoning and trade-offs

This document explains *why* the pipeline produces the correct Delta table even though
every hop in it is only **at-least-once**, and what was traded away to get there.

## 1. The problem in one paragraph

Debezium reads the Postgres write-ahead log through a replication slot and publishes one
Kafka record per row change. Kafka Connect commits source offsets periodically, so after a
connector restart some changes are **re-published**. Kafka orders records only **within a
partition**, and Spark may re-run a micro-batch after a failure. The sink therefore sees
duplicates, re-deliveries after newer changes, and replays of whole batches. The goal: the
Delta table must equal "the source table, as of the last applied LSN", regardless.

## 2. The three layers of protection

| Layer | Protects against | Mechanism | Scope |
|---|---|---|---|
| **L1 – Batch idempotency** | Spark re-running batch *N* after a crash between the Delta commit and the checkpoint commit | `foreachBatch` + Delta app transaction (`txnAppId = app-id`, `txnVersion = batchId`). Delta records the pair in the log; a second commit with `txnVersion <= last` is skipped. | whole micro-batch |
| **L2 – Record dedupe** | the same change delivered twice close together (connector restart, producer retry) | `withWatermark(event_time) + dropDuplicatesWithinWatermark(topic, key, lsn)` in the stream, and `row_number() over (partition by pk order by lsn desc) = 1` inside the batch | within watermark / within batch |
| **L3 – Version guard** | anything that slipped through: re-delivery after a newer change, replay of old offsets, out-of-order partitions | `MERGE … WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *` with **soft deletes** | forever (state is in the table) |

L3 alone is sufficient for **correctness of the final table state**; L1 and L2 exist to make
it **cheap** (no wasted MERGE rewrites, no duplicate DLQ rows, stable metrics) and to make
non-idempotent side effects (DLQ appends, audit tables) safe.

### Why "effectively exactly-once"

Spark's micro-batch protocol is: (1) write the offset range for batch *N* to the
checkpoint's offset log, (2) run the batch, (3) write the commit log entry for *N*. A crash
can happen between any two steps:

- **Before (2) finishes:** no Delta commit exists → on restart *N* is re-run with the same
  offsets and the same `batchId`, commits once.
- **After the Delta commit, before (3):** on restart *N* is re-run; Delta sees
  `txnVersion = N` for this `txnAppId` already in the log and skips the write (L1).
- **A table written in batch N but another table not** (multi-table batch): each table has
  its own transaction log entry; tables already committed skip, others commit. The result
  is the same as an uninterrupted run.

The local simulation reproduces the second case explicitly
(`test_crash_between_sink_commit_and_checkpoint_is_harmless`).

### Why the version guard uses the LSN

`source.lsn` is the position of the change in the Postgres WAL and is monotonic for a given
row (a row cannot be changed by two transactions that commit at the same LSN). Kafka
offsets are only ordered *per partition* and are re-assigned on re-publish, and wall-clock
timestamps can tie or skew. LSN is therefore the only reliable "version" for
last-writer-wins. Ties (same LSN) only happen for exact duplicates, which makes the strict
`>` comparison an idempotency check as well.

> Other connectors expose different positions (MySQL: `file`/`pos`/`row`, SQL Server:
> `commit_lsn`/`change_lsn`, MongoDB: resume token). The parser isolates this in
> `ChangeEvent.order_key`; porting means changing that one tuple.

## 3. Why soft deletes

With hard deletes, `WHEN MATCHED AND s.op = 'd' THEN DELETE` removes the row **and its
`_lsn`**. If an older insert or update for that key is re-delivered later, there is no row
to compare against, `WHEN NOT MATCHED THEN INSERT` fires, and the deleted row is
**resurrected**. Keeping a tombstone row (`_is_deleted = true`, `_lsn = delete LSN`) keeps
the guard working. Costs and mitigations:

| Cost | Mitigation |
|---|---|
| Consumers must filter `NOT _is_deleted` | publish a view, or a "gold" table built from Change Data Feed |
| Tombstones accumulate | retention job: hard-delete tombstones older than *max replay horizon* (e.g. Kafka retention + 1 day), then `VACUUM` |
| PII "right to be forgotten" | tombstone keeps the last known values; null out non-key columns on delete if required (one-line change in `to_target_row`) |

A delete for a key the table has never seen still inserts a tombstone — otherwise the
earlier insert that arrives late would create a row that should not exist.

## 4. Watermarks: what they are for here

The watermark (`--watermark`, default 10 minutes, on `source.ts_ms`) does **not** decide
correctness — the LSN guard does. It bounds the **state** of
`dropDuplicatesWithinWatermark`; without it, dedupe state would grow forever.

Consequence: an event whose commit time is older than the watermark is dropped by the
stateful operator. Such an event is either

1. **stale** (a newer change for the key is already applied) — dropping it is correct; or
2. **genuinely missing** (e.g. a partition stalled for longer than the watermark) — the
   table is temporarily wrong for that key.

Spark reports these as `numRowsDroppedByWatermark` in query progress; alert on non-zero.
The local simulation goes one step further and **quarantines** them so they are visible.
Recovery is a replay with a wider watermark (see [REPLAY.md](REPLAY.md)); the LSN guard
makes that replay safe, case 1 events become no-ops and case 2 events are applied.

Choosing the delay: larger = more state and memory, fewer dropped events; it should exceed
the worst realistic **skew between partitions** plus connector restart time. Snapshot rows
(`op = r`) are never treated as late by the simulator because their `ts_ms` is the
snapshot time, not a commit time.

## 5. Schema drift

- Debezium emits the new column in `after` as soon as the `ALTER TABLE` is committed.
- Inside `foreachBatch` the stream is a static DataFrame, so the job **infers** the row
  schema from that batch's JSON images and MERGEs with
  `spark.databricks.delta.schema.autoMerge.enabled=true`: **added columns** are appended to
  the Delta schema; rows written before the change read `NULL`.
- **Dropped columns** are absent from `after`; because `UPDATE SET *` overwrites the whole
  row, they become `NULL` for updated rows (the simulator does the same: the reference
  table replaces the row).
- **Type changes** (e.g. `INT → TEXT`) are rejected by Delta and fail the batch. That is
  deliberate: silently widening types in a lakehouse breaks downstream consumers. Handle with
  an explicit migration (new column, backfill) — or move to Avro + Schema Registry with
  enforced compatibility (roadmap).

Per-batch inference is a pragmatic choice for a demo. In production, prefer a registry
or a declared schema per table with an explicit "allow additive" policy.

## 6. Trade-offs considered

| Decision | Alternative | Why this choice |
|---|---|---|
| `foreachBatch` + `MERGE` | Append-only bronze + periodic compaction to silver | MERGE gives a queryable current-state table with seconds of latency; an append-only change log is still easy to add (Delta Change Data Feed) |
| One stream, many tables (topic pattern) | One stream per table | Fewer clusters/checkpoints; cost is that a poison table can slow others — mitigated by DLQ routing |
| LSN guard in the MERGE condition | Rely only on dedupe + ordered processing | Ordering cannot be guaranteed across partitions, retries and replays; the guard makes replay a non-event |
| Soft deletes | Hard deletes | Prevents resurrection (§3) |
| JSON converter without schemas | Avro + Schema Registry | Zero extra infra for a reference project; parser handles both JSON shapes |
| `decimal.handling.mode=string` | `precise` (bytes) / `double` | No base64 decoding and no float rounding of money |
| `app-id` also names the checkpoint dir | Independent settings | Makes the most common replay mistake impossible (see REPLAY.md §"The txnVersion trap") |
| Kafka partitions by PK (Debezium default) | Single partition | Throughput; per-key ordering is preserved, cross-key ordering is not needed for row-level upserts |

## 7. Non-goals / known limits

- **Cross-table / transactional consistency.** An order and its customer may land in
  different micro-batches. Use Debezium's transaction metadata topic to batch by
  transaction if readers need it.
- **TRUNCATE** (`op = t`) and logical decoding messages (`op = m`) are routed to the DLQ.
- **Primary-key updates** appear as a delete of the old key + create of the new key
  (Debezium default); handled naturally, but the old key keeps a tombstone.
- **Throughput tuning** (file sizing, clustering on the PK, `maxOffsetsPerTrigger`) is out of
  scope; see roadmap.
- The Docker stack and Spark job are provided as a runnable reference; the automated tests
  verify the shared logic on the local simulation path (no JVM in CI).
