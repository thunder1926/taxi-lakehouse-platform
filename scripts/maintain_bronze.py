"""Measure Bronze file layout, compact data files, and expire old snapshots."""

import json
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

TABLE = "phase1.bronze.taxi_trips_raw"


def measure(spark):
    files = spark.sql(f"SELECT file_size_in_bytes FROM {TABLE}.files WHERE content = 0").collect()
    snapshots = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots").count()
    durations = []
    aggregate = None
    sql = f"SELECT CAST(event_time AS DATE) AS event_date, COUNT(*) AS rows, SUM(total_amount) AS total_amount FROM {TABLE} GROUP BY CAST(event_time AS DATE) ORDER BY event_date"
    for _ in range(3):
        started = time.perf_counter()
        aggregate = [
            {key: (value.isoformat() if hasattr(value, "isoformat") else value)
             for key, value in row.asDict().items()}
            for row in spark.sql(sql).collect()
        ]
        durations.append(time.perf_counter() - started)
    sizes = [int(row["file_size_in_bytes"]) for row in files]
    return {
        "data_file_count": len(sizes),
        "average_data_file_size_bytes": sum(sizes) / len(sizes) if sizes else None,
        "snapshot_count": snapshots,
        "aggregate_query_seconds": durations,
        "aggregate_query_median_seconds": statistics.median(durations),
        "aggregate_rows": aggregate,
    }


def main():
    started = time.perf_counter()
    started_at_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    spark = SparkSession.builder.appName("maintain-bronze").getOrCreate()
    result = {"table": TABLE, "status": "running", "started_at_utc": started_at_utc, "settings": {
        "rewrite_data_files": {"target-file-size-bytes": "134217728"},
        "expire_snapshots_older_than_seconds": 1,
        "aggregate_query_repetitions": 3,
    }}
    try:
        result["before"] = measure(spark)
        spark.sql("CALL phase1.system.rewrite_data_files(table => 'bronze.taxi_trips_raw', options => map('target-file-size-bytes', '134217728'))").collect()
        result["rewrite"] = {"status": "passed"}
        cutoff = (datetime.now(timezone.utc) - timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(f"CALL phase1.system.expire_snapshots(table => 'bronze.taxi_trips_raw', older_than => TIMESTAMP '{cutoff}', retain_last => 1)").collect()
        result["expire_snapshots"] = {"status": "passed", "older_than_utc": cutoff, "retain_last": 1}
        result["after"] = measure(spark)
        result["status"] = "passed"
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
        if "rewrite" not in result:
            result["rewrite"] = {"status": "failed", "error": result["error"]}
        elif "expire_snapshots" not in result:
            result["expire_snapshots"] = {"status": "blocked", "error": result["error"]}
    finally:
        result["elapsed_seconds"] = time.perf_counter() - started
        result["finished_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        Path("/workspace/results/phase2_compaction.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
        spark.stop()
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
