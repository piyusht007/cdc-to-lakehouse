# Replay & recovery runbook

Everything below is safe **because the MERGE is guarded by the source LSN** and deletes are
soft: re-applying old changes can never move a row backwards. Replays therefore only cost
compute; they cannot corrupt data. Read [DESIGN.md](DESIGN.md) for the reasoning.

## Key concepts

| Term | Where | Notes |
|---|---|---|
| **app-id** | `--app-id` | Delta `txnAppId` *and* checkpoint folder `<lake>/_checkpoints/<app-id>` |
| **checkpoint** | `<lake>/_checkpoints/<app-id>` (Spark) / `--checkpoint` file (simulator) | Kafka offsets, batch ids, watermark & dedupe state |
| **starting position** | `--starting-offsets` / `--starting-timestamp` | **Ignored if the checkpoint already exists** (Spark semantics, mirrored by the simulator) |
| **txnVersion** | Delta log | last batch id committed for an app-id, per table |

### The txnVersion trap

Batch ids restart at `0` in a new checkpoint. If you reuse an **old app-id** with a **new
checkpoint**, every batch whose id is `<=` the last committed `txnVersion` is silently
skipped by Delta. That is why the job derives the checkpoint directory from the app-id:
**a replay is always "new app-id"**. Use a descriptive one, e.g. `replay-2026-11-07-late-orders`.

---

## Playbooks

### 1. Restart after a crash / deploy (normal case)

Do nothing special: restart with the **same** `--app-id`. Spark resumes from the checkpoint;
a half-written batch is re-run and skipped by Delta if it had already committed.

```bash
spark-submit ... spark/cdc_stream.py --lake ./_lake --app-id main
```

Simulator equivalent: re-run the same command; it prints `nothing to do` if fully caught up.

### 2. Replay from an offset

Use when a bug in the job is fixed and a range must be re-processed, or to rebuild a table.

```bash
# offsets are per partition; -2 = earliest, -1 = latest (Kafka JSON syntax)
spark-submit ... spark/cdc_stream.py --lake ./_lake --app-id replay-001 \
  --starting-offsets '{"shop.public.orders":{"0":1200,"1":1180,"2":1210},"shop.public.customers":{"0":-2,"1":-2,"2":-2}}' \
  --available-now
```

- `--available-now` drains up to the current end and stops; then resume the live query (`--app-id main`).
- Find offsets with `kafka-consumer-groups.sh` (not used by Spark for commits) or from the
  checkpoint: `cat _lake/_checkpoints/main/offsets/<batchId>`.
- Simulator: `--starting-offset 0 --app-id replay-001 --checkpoint _lake/_checkpoints/replay-001.json`.

### 3. Replay from a timestamp

Use when you know *when* things went wrong ("since 09:00 UTC").

```bash
spark-submit ... spark/cdc_stream.py --lake ./_lake --app-id replay-0900 \
  --starting-timestamp 1793955600000 --available-now
```

Kafka resolves the timestamp per partition to the first offset with a broker timestamp
`>=` the value. Simulator: `--starting-timestamp-ms 1793955600000`.

> Note: the first micro-batch of a new query has **no watermark yet**, so a replay applies
> everything in its first batch. The simulator test `test_replay_from_timestamp` shows this.

### 4. Recover events dropped by the watermark

Symptoms: `numRowsDroppedByWatermark > 0` in Spark progress, or entries in
`_lake/_side_outputs/quarantine.jsonl` (simulator).

1. Find the earliest affected event time / offsets (quarantine file contains `offset` and `source_ts_ms`).
2. Replay that range with a **new app-id** and a **wide watermark**:

   ```bash
   spark-submit ... spark/cdc_stream.py --lake ./_lake --app-id reconcile-001 \
     --starting-timestamp <earliest broker ts> --watermark "7 days" --available-now
   ```

3. Events that were stale become no-ops; genuinely missing events are applied.
4. Consider raising `--watermark` on the live query if this recurs (cost: more state).

Simulator demo:

```bash
python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake
python -m cdc_lakehouse.simulate --input tests/fixtures/topic_dump.jsonl --out _lake \
  --app-id replay-1 --checkpoint _lake/_checkpoints/replay-1.json \
  --starting-offset 0 --watermark-delay-ms 86400000
```

### 5. Poison pills / dead letters

Malformed or unsupported records (invalid JSON, `op = t` truncate, unknown table) go to
`<lake>/_dead_letters` (Spark) or `_side_outputs/dead_letters.jsonl` (simulator) with topic,
partition and offset. Fix the cause, then replay **just those offsets** with a new app-id.
DLQ appends are themselves idempotent per batch (`txnAppId = <app-id>-dlq`).

### 6. Lost or corrupted checkpoint

1. Stop the query.
2. Determine a safe starting point: the **minimum** `_source_ts_ms` you trust minus margin,
   or simply `earliest` if Kafka retention still covers the table's history.
3. Start with a **new app-id** and that starting position. The LSN guard turns every
   already-applied change into a no-op.

Never "edit" the checkpoint in place. Never reuse the old app-id with a new checkpoint.

### 7. Kafka retention exceeded / full rebuild

If the needed offsets are gone, re-snapshot from the source:

```bash
# trigger an incremental snapshot via Debezium signalling (requires a signal table), or
# re-create the connector with a new slot + snapshot.mode=initial:
curl -X DELETE localhost:8083/connectors/shop-postgres-cdc
# edit slot.name / topic.prefix if needed, then
curl -X POST -H 'Content-Type: application/json' --data @connect/register-postgres.json localhost:8083/connectors
```

Snapshot rows (`op = r`) carry the snapshot LSN, so rows that changed later are not
overwritten by the snapshot, and rows that did not change are refreshed. Rows deleted at
the source while history was lost remain in Delta: rebuild into a **new table path**, then swap.

### 8. Replication slot health (source side)

A stopped connector keeps its slot, and Postgres retains WAL until the slot advances:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag
FROM pg_replication_slots;
```

Alert on growing lag. If the connector is being decommissioned: `SELECT pg_drop_replication_slot('shop_cdc_slot');`
`heartbeat.interval.ms` keeps the slot moving when captured tables are idle.

---

## Verification checklist after any replay

- [ ] `SELECT count(*) FROM delta.\`_lake/orders\` WHERE NOT _is_deleted` matches `SELECT count(*) FROM orders` at the source (allowing for in-flight changes).
- [ ] `max(_lsn)` per table did not decrease.
- [ ] `DESCRIBE HISTORY` shows `txnAppId = <replay app-id>` commits, and no unexpected schema changes.
- [ ] Dead-letter and quarantine outputs reviewed.
- [ ] Live query (`--app-id main`) is running again.
