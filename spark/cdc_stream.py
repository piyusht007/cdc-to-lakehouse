"""Spark Structured Streaming job: Debezium (Kafka) -> Delta Lake with LSN-guarded MERGE.

Run (from the repo root, with the docker stack up)::

    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.1 \
      spark/cdc_stream.py --bootstrap localhost:9092 --lake ./_lake --app-id main

The merge rules are the same as ``cdc_lakehouse.merge`` (unit-tested without a JVM):
newest LSN per key wins, deletes are soft (tombstone rows), stale events are no-ops,
and each micro-batch commit is idempotent through Delta's txnAppId/txnVersion.

Replay = new ``--app-id`` (which also selects a new checkpoint directory) plus
``--starting-offsets`` or ``--starting-timestamp``. See docs/REPLAY.md.
"""

from __future__ import annotations

import argparse
import json

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

TABLE_KEYS: dict[str, list[str]] = {"orders": ["id"], "customers": ["id"]}
VALID_OPS = ["c", "u", "d", "r"]

# before/after are kept as raw JSON strings here and parsed per table inside
# foreachBatch, where (unlike in the streaming plan) the schema may be inferred.
ENVELOPE_SCHEMA = StructType(
    [
        StructField("before", StringType()),
        StructField("after", StringType()),
        StructField("op", StringType()),
        StructField("ts_ms", LongType()),
        StructField(
            "source",
            StructType(
                [
                    StructField("table", StringType()),
                    StructField("lsn", LongType()),
                    StructField("ts_ms", LongType()),
                    StructField("txId", LongType()),
                    StructField("snapshot", StringType()),
                ]
            ),
        ),
    ]
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="CDC to lakehouse streaming job")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic-pattern", default=r"shop\.public\..*")
    p.add_argument("--lake", default="./_lake", help="root path for Delta tables")
    p.add_argument("--app-id", default="main", help="txnAppId; also names the checkpoint directory")
    p.add_argument("--starting-offsets", default="earliest", help='"earliest", "latest" or Kafka JSON')
    p.add_argument("--starting-timestamp", type=int, help="epoch ms; overrides --starting-offsets")
    p.add_argument("--watermark", default="10 minutes", help="allowed lateness on source commit time")
    p.add_argument("--max-offsets-per-trigger", type=int, default=10_000)
    p.add_argument("--trigger", default="10 seconds")
    p.add_argument("--available-now", action="store_true", help="drain what is available, then stop")
    return p.parse_args(argv)


def read_changes(spark: SparkSession, args: argparse.Namespace) -> DataFrame:
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribePattern", args.topic_pattern)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", "true")
    )
    # Only honoured when the checkpoint directory is new (Spark semantics).
    if args.starting_timestamp is not None:
        reader = reader.option("startingTimestamp", str(args.starting_timestamp))
    else:
        reader = reader.option("startingOffsets", args.starting_offsets)

    raw = reader.load()
    env = F.from_json(F.col("value").cast("string"), ENVELOPE_SCHEMA)
    return (
        raw.where(F.col("value").isNotNull())  # drop compaction tombstones
        .select(
            F.element_at(F.split("topic", r"\."), -1).alias("table"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_ts"),
            F.col("key").cast("string").alias("key_json"),
            F.col("value").cast("string").alias("raw_value"),
            env.alias("e"),
        )
        .select(
            "table",
            "topic",
            "partition",
            "offset",
            "kafka_ts",
            "key_json",
            "raw_value",
            F.col("e.op").alias("op"),
            F.col("e.before").alias("before"),
            F.col("e.after").alias("after"),
            F.col("e.source.lsn").alias("lsn"),
            F.col("e.source.ts_ms").alias("source_ts_ms"),
            F.coalesce(F.col("e.source.snapshot"), F.lit("false")).alias("snapshot"),
        )
        # Malformed rows get a sentinel event time so they are never dropped as late
        # and reach the dead-letter table inside foreachBatch.
        .withColumn(
            "event_time",
            F.timestamp_millis(F.coalesce("source_ts_ms", F.unix_millis(F.col("kafka_ts")))),
        )
    )


def _with_txn(spark: SparkSession, app_id: str, version: int):
    """Make the next Delta DML commit idempotent (Delta >= 2.3 idempotent DML)."""
    spark.conf.set("spark.databricks.delta.write.txnAppId", app_id)
    spark.conf.set("spark.databricks.delta.write.txnVersion", str(version))


def _clear_txn(spark: SparkSession) -> None:
    spark.conf.unset("spark.databricks.delta.write.txnAppId")
    spark.conf.unset("spark.databricks.delta.write.txnVersion")


def merge_table(spark: SparkSession, changes: DataFrame, table: str, path: str, app_id: str, batch_id: int):
    keys = TABLE_KEYS[table]
    image = F.when(F.col("op") == "d", F.col("before")).otherwise(F.col("after"))
    images = changes.select(image.alias("image"), "op", "lsn", "source_ts_ms")

    # Schema drift: infer the row schema from this micro-batch's JSON images.
    # Additive columns are then accepted by MERGE through schema auto-merge.
    row_schema = spark.read.json(images.select("image").rdd.map(lambda r: r[0])).schema

    rows = images.select(
        F.from_json("image", row_schema).alias("r"),
        F.col("lsn").alias("_lsn"),
        F.col("source_ts_ms").alias("_source_ts_ms"),
        F.col("op").alias("_op"),
        (F.col("op") == "d").cast(BooleanType()).alias("_is_deleted"),
    ).select("r.*", "_lsn", "_source_ts_ms", "_op", "_is_deleted")

    newest_first = Window.partitionBy(*keys).orderBy(F.desc("_lsn"), F.desc("_source_ts_ms"))
    latest = rows.withColumn("_rn", F.row_number().over(newest_first)).where("_rn = 1").drop("_rn")

    if not DeltaTable.isDeltaTable(spark, path):
        (
            latest.write.format("delta")
            .option("txnAppId", app_id)
            .option("txnVersion", batch_id)
            .mode("append")
            .save(path)
        )
        return

    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    _with_txn(spark, app_id, batch_id)
    try:
        (
            DeltaTable.forPath(spark, path)
            .alias("t")
            .merge(latest.alias("s"), on)
            .whenMatchedUpdateAll(condition="s._lsn > t._lsn")  # out-of-order / replay guard
            .whenNotMatchedInsertAll()
            .execute()
        )
    finally:
        _clear_txn(spark)


def make_batch_writer(spark: SparkSession, lake: str, app_id: str):
    def write_batch(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        try:
            valid = F.col("op").isin(VALID_OPS) & F.col("lsn").isNotNull()
            known = F.col("table").isin(list(TABLE_KEYS))

            dead = batch.where(~valid | ~known | F.col("op").isNull())
            if not dead.isEmpty():
                (
                    dead.select("topic", "partition", "offset", "kafka_ts", "key_json", "raw_value")
                    .withColumn("batch_id", F.lit(batch_id))
                    .write.format("delta")
                    .option("txnAppId", f"{app_id}-dlq")
                    .option("txnVersion", batch_id)
                    .mode("append")
                    .save(f"{lake}/_dead_letters")
                )

            good = batch.where(valid & known)
            tables = [r["table"] for r in good.select("table").distinct().collect()]
            for table in tables:
                merge_table(
                    spark, good.where(F.col("table") == table), table, f"{lake}/{table}", app_id, batch_id
                )
        finally:
            batch.unpersist()

    return write_batch


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName(f"cdc-to-lakehouse-{args.app_id}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    changes = (
        read_changes(spark, args)
        .withWatermark("event_time", args.watermark)
        # Drops replays of the same change (same key + LSN) while it is inside the
        # watermark; rows older than the watermark are dropped by this operator and
        # show up as numRowsDroppedByWatermark in the query progress.
        .dropDuplicatesWithinWatermark(["topic", "key_json", "lsn"])
    )

    writer = (
        changes.writeStream.foreachBatch(make_batch_writer(spark, args.lake, args.app_id))
        .option("checkpointLocation", f"{args.lake}/_checkpoints/{args.app_id}")
        .queryName(f"cdc-{args.app_id}")
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.available_now
        else writer.trigger(processingTime=args.trigger)
    )
    query = writer.start()
    print(json.dumps({"query": query.name, "id": str(query.id), "checkpoint": f"_checkpoints/{args.app_id}"}))
    query.awaitTermination()


if __name__ == "__main__":
    main()
