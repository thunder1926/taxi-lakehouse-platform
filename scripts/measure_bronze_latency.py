"""Measure broker-to-Bronze latency for one isolated producer interval."""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start-utc", required=True)
    parser.add_argument("--end-utc", required=True)
    parser.add_argument("--output", default="/workspace/results/phase2_latency.json")
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start_utc.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
    end = datetime.fromisoformat(args.end_utc.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
    spark = SparkSession.builder.appName("measure-bronze-latency").getOrCreate()
    latency = (
        spark.table("phase1.bronze.taxi_trips_raw")
        .where((F.col("kafka_timestamp") >= F.lit(start)) & (F.col("kafka_timestamp") <= F.lit(end)))
        .select(((F.unix_micros("ingested_at") - F.unix_micros("kafka_timestamp")) / 1_000_000.0).alias("latency_seconds"))
    )
    row = latency.agg(
        F.count("*").alias("rows"),
        F.expr("percentile_approx(latency_seconds, 0.50, 10000)").alias("p50_seconds"),
        F.expr("percentile_approx(latency_seconds, 0.95, 10000)").alias("p95_seconds"),
        F.avg("latency_seconds").alias("mean_seconds"),
        F.min("latency_seconds").alias("min_seconds"),
        F.max("latency_seconds").alias("max_seconds"),
    ).first().asDict()
    result = {"status": "passed" if row["rows"] > 0 else "failed", "filter_start_utc": args.start_utc,
              "filter_end_utc": args.end_utc, **row}
    Path(args.output).write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2, default=str))
    spark.stop()
    return 0 if result["rows"] > 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
