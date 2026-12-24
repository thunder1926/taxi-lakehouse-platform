"""Helper script for Phase 4.0c table backup and drop:
Supports:
  python scripts/phase4_backup_helper.py backup <output_json_path>
  python scripts/phase4_backup_helper.py drop <output_json_path>
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]

TABLES = {
    "silver_trips": "silver.silver_trips",
    "silver_trips_quarantine": "silver.silver_trips_quarantine",
    "fact_trips": "gold.fact_trips",
}


def do_backup(spark, out_path):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS backup_phase4")
    backup_counts = {}
    for short_name, fqn in TABLES.items():
        backup_fqn = f"backup_phase4.{short_name}"
        spark.sql(f"DROP TABLE IF EXISTS {backup_fqn}")
        spark.sql(f"CREATE TABLE {backup_fqn} AS SELECT * FROM {fqn}")
        count = spark.table(backup_fqn).count()
        backup_counts[short_name] = {
            "source_table": fqn,
            "backup_table": backup_fqn,
            "row_count": count,
        }
    res = {
        "action": "backup",
        "status": "passed",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "tables": backup_counts,
    }
    Path(out_path).write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(res, indent=2))
    return 0


def do_drop(spark, out_path):
    dropped = []
    for short_name in TABLES:
        backup_fqn = f"backup_phase4.{short_name}"
        spark.sql(f"DROP TABLE IF EXISTS {backup_fqn}")
        dropped.append(backup_fqn)
    try:
        spark.sql("DROP NAMESPACE IF EXISTS backup_phase4")
    except Exception as exc:
        pass
    res = {
        "action": "drop",
        "status": "passed",
        "dropped_at_utc": datetime.now(timezone.utc).isoformat(),
        "dropped_tables": dropped,
    }
    Path(out_path).write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(res, indent=2))
    return 0


def main():
    if len(sys.argv) < 3:
        print("Usage: phase4_backup_helper.py <backup|drop> <output_json_path>")
        return 1
    action = sys.argv[1]
    out_path = sys.argv[2]
    spark = SparkSession.builder.appName("phase4-backup-helper").getOrCreate()
    try:
        if action == "backup":
            return do_backup(spark, out_path)
        elif action == "drop":
            return do_drop(spark, out_path)
        else:
            raise ValueError(f"Unknown action {action}")
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
