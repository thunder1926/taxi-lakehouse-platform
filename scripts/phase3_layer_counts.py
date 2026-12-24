import json
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("phase3-layer-counts").getOrCreate()
tables = {
    "bronze": "phase1.bronze.taxi_trips_raw",
    "deduplicated": "staging.stg_trips",
    "silver": "silver.silver_trips",
    "quarantine": "silver.silver_trips_quarantine",
    "fact": "gold.fact_trips",
}
counts = {}
for layer, table in tables.items():
    df = spark.table(table)
    count = df.count()
    counts[layer] = {"table": table, "row_count": count}
    if layer in ("silver", "quarantine", "fact"):
        key = "event_id"
        counts[layer]["distinct_key_count"] = df.select(key).distinct().count()
        if "rule_violations" in df.columns:
            violations = (df.select(F.explode_outer("rule_violations").alias("rule"))
                          .where(F.col("rule").isNotNull()).groupBy("rule").count()
                          .orderBy("rule").collect())
            counts[layer]["per_rule_violation_counts"] = {r["rule"]: r["count"] for r in violations}
counts["staging_unique_event_id_count"] = spark.table("staging.stg_trips").select("event_id").distinct().count()
staged = spark.table("staging.stg_trips")
def counts_for_array(column_name):
    rows = (staged.select(F.explode_outer(column_name).alias("rule"))
            .where(F.col("rule").isNotNull()).groupBy("rule").count()
            .orderBy("rule").collect())
    return {r["rule"]: r["count"] for r in rows}
counts["per_rule_violation_counts"] = counts_for_array("rule_violations")
counts["per_rule_flag_counts"] = counts_for_array("quality_flags")
counts["reconciliation"] = {
    "distinct_bronze_event_ids": spark.table(tables["bronze"]).select("event_id").distinct().count(),
    "silver_plus_quarantine": counts["silver"]["row_count"] + counts["quarantine"]["row_count"]
}
counts["reconciliation"]["passed"] = counts["reconciliation"]["distinct_bronze_event_ids"] == counts["reconciliation"]["silver_plus_quarantine"]
counts["quarantine_share_of_deduplicated_rows"] = counts["quarantine"]["row_count"] / counts["deduplicated"]["row_count"]
counts["generated_at_utc"] = datetime.now(timezone.utc).isoformat()
zero_layers = [name for name, value in counts.items()
               if isinstance(value, dict) and "row_count" in value and value["row_count"] == 0]
counts["zero_row_layers"] = zero_layers
counts["status"] = "failed_zero_row_layer" if zero_layers else "passed"
Path("/workspace/results/phase3_layer_counts.json").write_text(json.dumps(counts, indent=2) + "\n", encoding="utf-8")
if zero_layers:
    raise RuntimeError("Layer count measurement found zero rows in: " + ", ".join(zero_layers))
print(json.dumps(counts, indent=2))
spark.stop()
