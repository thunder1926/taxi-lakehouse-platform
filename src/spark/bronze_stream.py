"""Append Kafka events and rejects to Iceberg bronze tables."""

from __future__ import annotations

import os
import json
import threading
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from contract.event_schema import spark_schema


TOPIC = os.getenv("KAFKA_TOPIC", "taxi.trips.raw")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
CATALOG = os.getenv("ICEBERG_CATALOG", "phase1")
BRONZE = f"{CATALOG}.bronze.taxi_trips_raw"
REJECTS = f"{CATALOG}.bronze.taxi_trips_rejects"


def _ensure_tables(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
    bronze_fields = [
        StructField(field.name, TimestampType() if field.name == "event_time" else field.dataType, field.nullable)
        for field in spark_schema().fields
    ]
    bronze_schema = StructType(
        bronze_fields
        + [
            StructField("kafka_topic", StringType(), False),
            StructField("kafka_partition", IntegerType(), False),
            StructField("kafka_offset", LongType(), False),
            StructField("kafka_timestamp", TimestampType(), True),
            StructField("ingested_at", TimestampType(), False),
        ]
    )
    if not spark.catalog.tableExists(BRONZE):
        empty = spark.createDataFrame([], bronze_schema)
        (empty.writeTo(BRONZE).using("iceberg")
         .partitionedBy(F.days("event_time")).create())
    reject_schema = StructType(
        [
            StructField("raw_payload", StringType(), True),
            StructField("kafka_topic", StringType(), False),
            StructField("kafka_partition", IntegerType(), False),
            StructField("kafka_offset", LongType(), False),
            StructField("kafka_timestamp", TimestampType(), True),
            StructField("ingested_at", TimestampType(), False),
            StructField("reject_reason", StringType(), False),
        ]
    )
    if not spark.catalog.tableExists(REJECTS):
        spark.createDataFrame([], reject_schema).writeTo(REJECTS).using("iceberg").create()


def _merge_by_kafka_coordinates(rows: DataFrame, table: str, batch_id: int, kind: str) -> None:
    """Insert a micro-batch once per Kafka coordinate, including after checkpoint replay."""
    temp_name = f"_{kind}_batch_{batch_id}"
    rows.createOrReplaceTempView(temp_name)
    columns = rows.columns
    insert_columns = ", ".join(f"`{column}`" for column in columns)
    insert_values = ", ".join(f"source.`{column}`" for column in columns)
    spark = rows.sparkSession
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING {temp_name} AS source
          ON target.kafka_topic = source.kafka_topic
         AND target.kafka_partition = source.kafka_partition
         AND target.kafka_offset = source.kafka_offset
        WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})
    """)
    spark.catalog.dropTempView(temp_name)


def _write_batch(batch: DataFrame, batch_id: int) -> None:
    # foreachBatch gives us a bounded batch, but each Iceberg append is an
    # action. Persist the Kafka-backed input so the Bronze and rejects writes
    # consume the same offsets instead of evaluating the source twice.
    batch.persist()
    try:
        parse_schema = StructType(spark_schema().fields + [StructField("_corrupt_record", StringType(), True)])
        parsed = (
            batch.withColumn("raw_payload", F.col("value").cast("string"))
            .withColumn("event", F.from_json(F.col("raw_payload"), parse_schema,
                                              {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}))
            .withColumn("event_time_parsed", F.to_timestamp(F.col("event.event_time")))
            .withColumn("ingested_at", F.current_timestamp())
        )
        valid_condition = F.coalesce((
            F.col("event").isNotNull()
            & F.col("event.event_id").isNotNull()
            & F.col("event.event_time").isNotNull()
            & F.col("event_time_parsed").isNotNull()
            & (F.col("event.schema_version") == 1)
        ), F.lit(False))
        bronze_rows = parsed.where(valid_condition).select(
            *[
                (F.col("event_time_parsed") if field == "event_time" else F.col(f"event.{field}")).alias(field)
                for field in spark_schema().fieldNames()
            ],
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("ingested_at"),
        )
        _merge_by_kafka_coordinates(bronze_rows, BRONZE, batch_id, "bronze")
        rejects = parsed.where(~valid_condition).select(
            F.col("raw_payload"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("ingested_at"),
            F.when(F.col("raw_payload").isNull() | (F.col("raw_payload") == ""), "empty_value")
            .when(F.col("event").isNull() | F.col("event._corrupt_record").isNotNull(), "invalid_json_or_contract")
            .when(F.col("event.event_id").isNull(), "missing_event_id")
            .when(F.col("event.event_time").isNull() | F.col("event_time_parsed").isNull(), "missing_or_invalid_event_time")
            .otherwise("missing_or_invalid_required_field")
            .alias("reject_reason"),
        )
        _merge_by_kafka_coordinates(rejects, REJECTS, batch_id, "rejects")
    finally:
        batch.unpersist()


def main() -> None:
    trigger = os.getenv("TRIGGER_INTERVAL", "10 seconds")
    max_offsets = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")
    checkpoint = os.getenv("CHECKPOINT_LOCATION", "/checkpoints/bronze")
    starting = os.getenv("STARTING_OFFSETS", "earliest")
    spark = SparkSession.builder.appName("taxi-bronze-stream").getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    class ProgressListener(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            progress_path = os.getenv("QUERY_PROGRESS_FILE", "/workspace/results/phase2_query_progress.jsonl")
            Path(progress_path).parent.mkdir(parents=True, exist_ok=True)
            with open(progress_path, "a", encoding="utf-8") as output:
                output.write(event.progress.json + "\n")

        def onQueryTerminated(self, event):
            pass

        def onQueryIdle(self, event):
            pass

    spark.streams.addListener(ProgressListener())
    _ensure_tables(spark)
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting)
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
    )
    query = (
        stream.writeStream.foreachBatch(_write_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=trigger)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
