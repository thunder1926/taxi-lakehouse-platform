"""Correct the reason on the first failed invalid-JSON test record by Kafka coordinate."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

TABLE = "phase1.bronze.taxi_trips_rejects"
INPUT = Path("/workspace/results/phase2_reject_diagnosis.json")
OUTPUT = Path("/workspace/results/phase2_reject_reason_correction.json")


def main():
    spark = SparkSession.builder.appName("correct-phase2-reject-reason").getOrCreate()
    diagnosis = json.loads(INPUT.read_text(encoding="utf-8"))
    item = next(message for message in diagnosis["messages"] if message["label"] == "invalid_json")
    timestamp = datetime.fromtimestamp(item["kafka_timestamp_ms"] / 1000, timezone.utc).replace(tzinfo=None)
    key = (item["partition"], item["offset"])
    before = spark.table(TABLE).where((F.col("kafka_partition") == key[0]) & (F.col("kafka_offset") == key[1]))
    before_rows = [row.asDict(recursive=True) for row in before.collect()]
    schema = StructType([
        StructField("raw_payload", StringType(), True), StructField("kafka_topic", StringType(), False),
        StructField("kafka_partition", IntegerType(), False), StructField("kafka_offset", LongType(), False),
        StructField("kafka_timestamp", TimestampType(), True), StructField("ingested_at", TimestampType(), False),
        StructField("reject_reason", StringType(), False),
    ])
    replacement = spark.createDataFrame([(
        item["observed_payload"], item["topic"], key[0], key[1], timestamp,
        datetime.now(timezone.utc).replace(tzinfo=None), "invalid_json_or_contract"
    )], schema)
    condition = (F.col("kafka_partition") == key[0]) & (F.col("kafka_offset") == key[1])
    replacement.writeTo(TABLE).overwrite(condition)
    after_rows = [row.asDict(recursive=True) for row in spark.table(TABLE)
                  .where((F.col("kafka_partition") == key[0]) & (F.col("kafka_offset") == key[1])).collect()]
    result = {"status": "passed" if len(after_rows) == 1 and after_rows[0]["reject_reason"] == "invalid_json_or_contract" else "failed",
              "coordinate": {"partition": key[0], "offset": key[1]},
              "before_rows": before_rows, "after_rows": after_rows,
              "operation": "Iceberg DataFrameWriterV2 overwrite by exact Kafka coordinate"}
    OUTPUT.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2, default=str))
    spark.stop()
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
