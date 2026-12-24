"""Capture row counts and deterministic aggregate checksums for Phase 3 tables."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


TABLES = {
    "trip_quality_rules": ("staging.trip_quality_rules", ["event_id"]),
    "stg_trips": ("staging.stg_trips", ["event_id"]),
    "silver_trips": ("silver.silver_trips", ["event_id"]),
    "silver_trips_quarantine": ("silver.silver_trips_quarantine", ["event_id"]),
    "dim_date": ("gold.dim_date", ["date_key"]),
    "dim_payment_type": ("gold.dim_payment_type", ["payment_type_key"]),
    "dim_rate_code": ("gold.dim_rate_code", ["rate_code_key"]),
    "dim_zone": ("gold.dim_zone", ["zone_id"]),
    "fact_trips": ("gold.fact_trips", ["event_id"]),
    "mart_daily_revenue_by_borough": ("gold.mart_daily_revenue_by_borough", ["pickup_date", "borough"]),
    "mart_hourly_demand_by_zone": ("gold.mart_hourly_demand_by_zone", ["pickup_date", "pickup_hour", "zone_id"]),
    "mart_top_pickup_zones_daily": ("gold.mart_top_pickup_zones_daily", ["pickup_date", "zone_id"]),
}


def main():
    output_path = sys.argv[1] if len(sys.argv) > 1 else "/workspace/results/phase3_table_fingerprints.json"
    spark = SparkSession.builder.appName("phase3-table-fingerprints").getOrCreate()
    result = {"status": "running", "generated_at_utc": datetime.now(timezone.utc).isoformat(), "tables": {}}
    for name, (table, key_columns) in TABLES.items():
        df = spark.table(table)
        missing = [column for column in key_columns if column not in df.columns]
        if missing:
            raise RuntimeError(f"{table} missing checksum key columns: {missing}")
        all_hash = F.xxhash64(*[F.col(column) for column in df.columns]).cast("decimal(38,0)")
        key_hash = F.xxhash64(*[F.col(column) for column in key_columns]).cast("decimal(38,0)")
        metrics = df.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum(key_hash).alias("key_hash_sum"),
            F.sum(all_hash).alias("row_hash_sum"),
        ).first().asDict()
        result["tables"][name] = {
            "table": table,
            "key_columns": key_columns,
            "row_count": metrics["row_count"],
            "key_hash_sum": str(metrics["key_hash_sum"] or 0),
            "row_hash_sum": str(metrics["row_hash_sum"] or 0),
        }
    result["status"] = "passed"
    Path(output_path).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
