"""4.0a: Capture business-column-only checksums for silver_trips,
silver_trips_quarantine, and fact_trips, plus mart row counts and checksums.

Ingestion metadata excluded from checksums:
  silver_trips / silver_trips_quarantine: kafka_topic, kafka_partition,
      kafka_offset, kafka_timestamp, ingested_at
  fact_trips: ingested_at

The checksum is xxhash64 over business columns, summed across rows (order-
independent). Mart checksums cover all mart columns (there is no ingestion
metadata in the marts).
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
RESULT_PATH = ROOT / "results/phase4_baseline.json"

# Columns that are INGESTION metadata – excluded from business checksums.
INGESTION_COLS = {"kafka_topic", "kafka_partition", "kafka_offset",
                  "kafka_timestamp", "ingested_at"}

TABLES = {
    "silver_trips": "silver.silver_trips",
    "silver_trips_quarantine": "silver.silver_trips_quarantine",
    "fact_trips": "gold.fact_trips",
    "mart_daily_revenue_by_borough": "gold.mart_daily_revenue_by_borough",
    "mart_hourly_demand_by_zone": "gold.mart_hourly_demand_by_zone",
    "mart_top_pickup_zones_daily": "gold.mart_top_pickup_zones_daily",
}


def checksum_entry(spark, name, fqn):
    df = spark.table(fqn)
    all_cols = df.columns
    business_cols = [c for c in all_cols if c not in INGESTION_COLS]
    if not business_cols:
        raise RuntimeError(f"{fqn}: no business columns remain after excluding ingestion metadata")
    h = F.xxhash64(*[F.col(c) for c in business_cols]).cast("decimal(38,0)")
    agg = df.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.sum(h).alias("business_hash_sum"),
    ).first().asDict()
    return {
        "table": fqn,
        "row_count": agg["row_count"],
        "business_columns": business_cols,
        "excluded_ingestion_columns": [c for c in all_cols if c in INGESTION_COLS],
        "business_hash_sum": str(agg["business_hash_sum"] or 0),
    }


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else str(RESULT_PATH)
    spark = SparkSession.builder.appName("phase4-baseline").getOrCreate()
    result = {
        "status": "running",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "Phase 4.0a baseline: business-column checksums excluding kafka coordinates, kafka_timestamp, and ingested_at",
        "tables": {},
    }
    try:
        for name, fqn in TABLES.items():
            result["tables"][name] = checksum_entry(spark, name, fqn)
        # Record dim_date baseline state and stg_trips pickup_datetime bounds
        dim_date_df = spark.table("gold.dim_date")
        dim_date_stats = dim_date_df.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.min("date_day").alias("min_date"),
            F.max("date_day").alias("max_date"),
            F.min("date_key").alias("min_date_key"),
            F.max("date_key").alias("max_date_key"),
        ).first().asDict()
        result["dim_date_baseline"] = {
            "table": "gold.dim_date",
            "row_count": dim_date_stats["row_count"],
            "min_date": str(dim_date_stats["min_date"]),
            "max_date": str(dim_date_stats["max_date"]),
            "min_date_key": dim_date_stats["min_date_key"],
            "max_date_key": dim_date_stats["max_date_key"],
        }
        stg_df = spark.table("staging.stg_trips")
        stg_stats = stg_df.agg(
            F.min(F.to_date("pickup_datetime")).alias("min_pickup_date"),
            F.max(F.to_date("pickup_datetime")).alias("max_pickup_date"),
        ).first().asDict()
        result["stg_trips_pickup_date_bounds"] = {
            "min_pickup_date": str(stg_stats["min_pickup_date"]),
            "max_pickup_date": str(stg_stats["max_pickup_date"]),
        }
        # Confirm expected row counts
        silver = result["tables"]["silver_trips"]["row_count"]
        quarantine = result["tables"]["silver_trips_quarantine"]["row_count"]
        fact = result["tables"]["fact_trips"]["row_count"]
        result["expected_row_counts"] = {
            "silver_trips": 2964489,
            "silver_trips_quarantine": 135,
            "fact_trips": 2964489,
        }
        result["row_count_check"] = {
            "silver_trips": "passed" if silver == 2964489 else f"FAILED: got {silver}",
            "silver_trips_quarantine": "passed" if quarantine == 135 else f"FAILED: got {quarantine}",
            "fact_trips": "passed" if fact == 2964489 else f"FAILED: got {fact}",
        }
        all_ok = (silver == 2964489 and quarantine == 135 and fact == 2964489)
        result["status"] = "passed" if all_ok else "failed"
        if not all_ok:
            result["error"] = "Row counts do not match Phase 3 expected values"
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    Path(out).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    spark.stop()
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
