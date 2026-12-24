"""Verify a streamed checkpoint marker by Kafka coordinate, not event ID."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--partition", type=int, required=True)
    parser.add_argument("--offset", type=int, required=True)
    parser.add_argument("--output", default="/workspace/results/phase3_checkpoint_marker_coordinate.json")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("phase3-checkpoint-marker-coordinate").getOrCreate()
    bronze = spark.table("phase1.bronze.taxi_trips_raw")
    count = bronze.where(
        (F.col("kafka_partition") == args.partition)
        & (F.col("kafka_offset") == args.offset)
    ).count()
    result = {
        "status": "passed" if count == 1 else "failed",
        "marker_kafka_coordinate": {"topic": "taxi.trips.raw", "partition": args.partition, "offset": args.offset},
        "bronze_rows_at_coordinate": count,
        "expected": 1,
    }
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    spark.stop()
    return 0 if count == 1 else 2


if __name__ == "__main__":
    raise SystemExit(main())
