"""Idempotently restore previously dropped malformed coordinates to Iceberg rejects."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, "/workspace/src")
from contract.event_schema import spark_schema

INPUT = Path("/workspace/results/phase2_reject_backfill_input.json")
OUTPUT = Path("/workspace/results/phase2_reject_backfill.json")
TABLE = "phase1.bronze.taxi_trips_rejects"


def main():
    spark = SparkSession.builder.appName("backfill-phase2-rejects").getOrCreate()
    source = json.loads(INPUT.read_text(encoding="utf-8"))
    raw = [dict(topic=m["topic"], partition=m["partition"], offset=m["offset"], raw_payload=m["raw_payload"],
                kafka_timestamp=datetime.fromtimestamp(m["kafka_timestamp_ms"] / 1000, timezone.utc).replace(tzinfo=None))
           for m in source["messages"]]
    schema = StructType([StructField("topic", StringType(), False), StructField("partition", IntegerType(), False),
                         StructField("offset", LongType(), False), StructField("raw_payload", StringType(), True),
                         StructField("kafka_timestamp", TimestampType(), True)])
    candidates = spark.createDataFrame(raw, schema)
    existing = spark.table(TABLE).select("kafka_partition", "kafka_offset").distinct()
    candidates = candidates.alias("candidate").join(existing.alias("existing"),
        (F.col("candidate.partition") == F.col("existing.kafka_partition"))
        & (F.col("candidate.offset") == F.col("existing.kafka_offset")), "left_anti").select("candidate.*")
    parse_schema = StructType(spark_schema().fields + [StructField("_corrupt_record", StringType(), True)])
    parsed = candidates.withColumn("event", F.from_json("raw_payload", parse_schema,
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}))
    reason = (F.when(F.col("raw_payload").isNull() | (F.col("raw_payload") == ""), "empty_value")
        .when(F.col("event").isNull() | F.col("event._corrupt_record").isNotNull(), "invalid_json_or_contract")
        .when(F.col("event.event_id").isNull(), "missing_event_id")
        .when(F.col("event.event_time").isNull(), "missing_or_invalid_event_time")
        .when(F.col("event.schema_version").isNull() | (F.col("event.schema_version") != 1), "invalid_json_or_contract")
        .otherwise("missing_or_invalid_required_field"))
    reject_rows = parsed.select(
        F.col("raw_payload"), F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.col("kafka_timestamp"), F.current_timestamp().alias("ingested_at"), reason.alias("reject_reason"))
    pending_rows = reject_rows.collect()
    if pending_rows:
        spark.createDataFrame(pending_rows, reject_rows.schema).writeTo(TABLE).append()
    present = spark.table(TABLE).select("kafka_partition", "kafka_offset").collect()
    present_coordinates = {(row["kafka_partition"], row["kafka_offset"]) for row in present}
    written = [{"kafka_partition": row["kafka_partition"], "kafka_offset": row["kafka_offset"],
                "reject_reason": row["reject_reason"]} for row in pending_rows]
    requested_coordinates = {(m["partition"], m["offset"]) for m in source["messages"]}
    recovered = requested_coordinates.issubset(present_coordinates)
    result = {"status": "passed" if recovered else "failed", "input_coordinate_count": len(raw),
              "inserted_count": len(pending_rows), "present_coordinate_count": len(requested_coordinates & present_coordinates),
              "inserted_coordinates": written,
              "note": "Idempotent coordinate-specific repair after the initial rejects invariant failure."}
    OUTPUT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    spark.stop()
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
