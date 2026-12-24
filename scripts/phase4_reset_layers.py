"""Drop Phase 4 pipeline tables before the explicitly requested clean backfill."""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession

TABLES = [
    "phase1.bronze.taxi_trips_raw", "phase1.bronze.taxi_trips_rejects",
    "phase1.staging.stg_trips", "phase1.staging.trip_quality_rules",
    "phase1.silver.silver_trips", "phase1.silver.silver_trips_quarantine",
    "phase1.gold.fact_trips", "phase1.gold.dim_date",
    "phase1.gold.dim_payment_type", "phase1.gold.dim_rate_code",
    "phase1.gold.dim_zone", "phase1.gold.mart_daily_revenue_by_borough",
    "phase1.gold.mart_hourly_demand_by_zone", "phase1.gold.mart_top_pickup_zones_daily",
    "phase1.default.payment_type", "phase1.default.rate_code",
    "phase1.default.taxi_zone_lookup",
]

def main():
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/workspace/results/phase4_layer_reset.json")
    spark = SparkSession.builder.appName("phase4-clean-room-reset").getOrCreate()
    dropped = []
    try:
        for table in TABLES:
            spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
            dropped.append(table)
        result = {"status": "passed", "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                  "action": "DROP TABLE IF EXISTS ... PURGE for explicitly requested Phase 4 clean backfill",
                  "tables_reset": dropped}
        out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
        return 0
    except Exception as exc:
        result = {"status": "failed", "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                  "tables_reset": dropped, "error": f"{type(exc).__name__}: {exc}"}
        out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
        return 2
    finally:
        spark.stop()

if __name__ == "__main__":
    raise SystemExit(main())
