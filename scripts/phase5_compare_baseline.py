"""Compare the six Phase 4 baseline tables through Spark Thrift using the same xxhash64 sum."""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyhive import hive

ROOT = Path("/workspace")
BASELINE_PATH = ROOT / "results/phase4_baseline.json"


def quote_identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def checksum_sql(table: str, columns: list[str]) -> str:
    if not columns:
        raise ValueError("business column list cannot be empty")
    hash_expr = "xxhash64(%s)" % ", ".join(quote_identifier(c) for c in columns)
    return "select count(1), sum(cast(%s as decimal(38,0))) from %s" % (
        hash_expr,
        ".".join(quote_identifier(part) for part in ("phase1." + table).split(".")),
    )


def main() -> int:
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    if baseline.get("status") != "passed":
        raise RuntimeError("Phase 4 baseline status is not passed")
    conn = hive.Connection(host="spark-thrift", port=10000, username="spark")
    cursor = conn.cursor()
    tables: dict[str, Any] = {}
    try:
        for name, expected in baseline["tables"].items():
            cursor.execute(checksum_sql(expected["table"], expected["business_columns"]))
            row_count, hash_sum = cursor.fetchone()
            observed = {
                "table": expected["table"],
                "row_count": int(row_count),
                "business_columns": expected["business_columns"],
                "business_hash_sum": str(hash_sum or 0),
            }
            observed["matches_baseline"] = (
                observed["row_count"] == int(expected["row_count"])
                and observed["business_columns"] == expected["business_columns"]
                and observed["business_hash_sum"] == str(expected["business_hash_sum"])
            )
            observed["expected"] = {
                "row_count": expected["row_count"],
                "business_hash_sum": str(expected["business_hash_sum"]),
            }
            tables[name] = observed
    finally:
        cursor.close()
        conn.close()
    result = {
        "status": "passed" if all(t["matches_baseline"] for t in tables.values()) else "failed",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "method": "same business column lists as results/phase4_baseline.json; sum(cast(xxhash64(columns...) as decimal(38,0))) over rows, order-independent",
        "baseline": "results/phase4_baseline.json",
        "table_count": len(tables),
        "tables": tables,
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
