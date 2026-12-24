"""Read-only Phase 4 mart and core-table count check via Spark Thrift."""
from __future__ import annotations

import json
import os

from pyhive import hive


TABLES = (
    "phase1.silver.silver_trips",
    "phase1.silver.silver_trips_quarantine",
    "phase1.gold.fact_trips",
    "phase1.gold.mart_daily_revenue_by_borough",
    "phase1.gold.mart_hourly_demand_by_zone",
    "phase1.gold.mart_top_pickup_zones_daily",
)


def main() -> None:
    connection = hive.Connection(host=os.getenv("SPARK_THRIFT_HOST", "spark-thrift"), port=10000, username="spark")
    cursor = connection.cursor()
    counts = {}
    for table in TABLES:
        cursor.execute(f"SELECT count(1) FROM {table}")
        counts[table] = cursor.fetchone()[0]
    cursor.close()
    connection.close()
    print(json.dumps(counts, sort_keys=True))


if __name__ == "__main__":
    main()
