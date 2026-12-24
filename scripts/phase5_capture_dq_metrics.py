"""Read partition DQ metrics through Spark Thrift and emit their baseline profile."""

from __future__ import annotations

import json
import math
import statistics
import sys
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, Iterable, List

from pyhive import hive

from quality_gate import COUNT_METRICS, DRIFT_METRICS, RATE_METRICS


ROOT = "/workspace"
DAILY_KEYS = ["2024-01-%02d" % day for day in range(1, 32)]
PARTITION_KEYS = DAILY_KEYS + ["outliers"]
METRICS = list(COUNT_METRICS) + list(RATE_METRICS) + list(DRIFT_METRICS)
METRIC_COLUMNS = ["partition_key"] + METRICS


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def _percentile(values: Iterable[float], probability: float) -> float:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        raise ValueError("cannot compute percentile from an empty value list")
    position = probability * (len(ordered) - 1)
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] + fraction * (ordered[upper] - ordered[lower])


def main() -> int:
    connection = hive.Connection(
        host="spark-thrift",
        port=10000,
        username="spark",
        configuration={"spark.sql.catalogImplementation": "in-memory"},
    )
    cursor = connection.cursor()
    select_columns = ", ".join(METRIC_COLUMNS)
    cursor.execute("select %s from phase1.staging.dq_partition_metrics order by partition_key" % select_columns)
    raw_rows = cursor.fetchall()
    cursor.close()
    connection.close()

    rows: List[Dict[str, Any]] = []
    for raw in raw_rows:
        rows.append({column: _json_value(value) for column, value in zip(METRIC_COLUMNS, raw)})
    keys = [row["partition_key"] for row in rows]
    if len(keys) != 32 or set(keys) != set(PARTITION_KEYS):
        raise RuntimeError("expected exactly the 31 January partitions plus outliers; observed keys=%s" % keys)

    distributions: Dict[str, Dict[str, float]] = {}
    for metric in METRICS:
        values = [float(row[metric]) for row in rows if row["partition_key"] in DAILY_KEYS and row[metric] is not None]
        if len(values) != 31:
            raise RuntimeError("%s has %s non-null daily values, expected 31" % (metric, len(values)))
        distributions[metric] = {
            "min": min(values),
            "median": statistics.median(values),
            "p95": _percentile(values, 0.95),
            "max": max(values),
        }

    result = {
        "status": "passed",
        "generated_at_utc": datetime.utcnow().isoformat(timespec="seconds") + "Z",
        "table": "phase1.staging.dq_partition_metrics",
        "partition_count": len(rows),
        "daily_partition_count": len(DAILY_KEYS),
        "daily_partition_keys": DAILY_KEYS,
        "outliers_partition_key": "outliers",
        "percentile_method": "linear interpolation at p*(n-1), p=0.95",
        "metric_columns": METRICS,
        "partition_metrics": rows,
        "daily_distributions": distributions,
        "outliers_metrics": next(row for row in rows if row["partition_key"] == "outliers"),
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
