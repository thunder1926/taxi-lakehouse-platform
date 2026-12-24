"""Wait until the Iceberg Bronze table contains the requested row count."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected", type=int, required=True)
    parser.add_argument("--timeout", type=int, default=3600)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--output", default="/workspace/results/phase2_bronze_count_wait.json")
    args = parser.parse_args()
    started = time.perf_counter()
    result = {"status": "running", "table": "phase1.bronze.taxi_trips_raw",
              "expected_rows": args.expected, "started_at_utc": utc_now(), "observations": [],
              "count_sample_count": 0}
    spark = SparkSession.builder.appName("wait-bronze-count").getOrCreate()
    try:
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            try:
                # Refresh the Iceberg snapshot in this long-lived Spark
                # session; otherwise repeated table() calls may count an old
                # snapshot and never observe the final append.
                spark.catalog.refreshTable(result["table"])
                count = spark.table(result["table"]).count()
            except AnalysisException as exc:
                message = str(exc)
                if "TABLE_OR_VIEW_NOT_FOUND" not in message and "UNRESOLVED_RELATION" not in message:
                    raise
                observation = {"at_utc": utc_now(), "bronze_rows": None,
                               "table_exists": False, "table_error": message}
                result["observations"].append(observation)
                time.sleep(args.interval)
                continue
            observation = {"at_utc": utc_now(), "bronze_rows": count, "table_exists": True}
            result["observations"].append(observation)
            result["count_sample_count"] += 1
            if count == args.expected:
                result["status"] = "passed"
                break
            if count > args.expected:
                result["status"] = "failed"
                result["error"] = f"Bronze row count exceeded expected: observed {count}, expected {args.expected}"
                break
            time.sleep(args.interval)
        else:
            result["status"] = "failed"
            last_count = next((x["bronze_rows"] for x in reversed(result["observations"])
                               if x.get("table_exists")), "unobserved")
            result["error"] = f"Timed out after {args.timeout} seconds with Bronze count {last_count}"
        if not result["count_sample_count"]:
            raise RuntimeError("Bronze count sampler collected zero count samples")
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        result["elapsed_seconds"] = time.perf_counter() - started
        result["finished_at_utc"] = utc_now()
        spark.stop()
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
