"""Measure the January trip-distance tail before setting the absurd-distance rule."""

import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("phase3-distance-tail-profile").getOrCreate()
bronze = spark.table("phase1.bronze.taxi_trips_raw")
thresholds = [50.0, 80.0, 100.0, 117.0, 200.0, 500.0, 1000.0, 10000.0]
quantiles = bronze.approxQuantile("trip_distance", [0.99, 0.995, 0.999, 0.9995, 0.9999, 1.0], 0.0001)
if not quantiles:
    raise RuntimeError("Distance-tail quantile measurement collected zero samples")
rows = bronze.agg(
    F.count(F.lit(1)).alias("row_count"),
    *[F.sum(F.when(F.col("trip_distance") > value, 1).otherwise(0)).alias(f"count_over_{int(value)}_miles") for value in thresholds],
).first().asDict()
top_values = [row.asDict() for row in bronze.where(F.col("trip_distance") > 50).groupBy("trip_distance").count().orderBy(F.desc("count"), F.desc("trip_distance")).limit(30).collect()]
result = {
    "status": "completed",
    "source": "phase1.bronze.taxi_trips_raw",
    "relative_error": 0.0001,
    "quantiles": {str(q): float(v) for q, v in zip([0.99, 0.995, 0.999, 0.9995, 0.9999, 1.0], quantiles)},
    "counts_over_miles": {key: int(value or 0) for key, value in rows.items() if key != "row_count"},
    "row_count": int(rows["row_count"]),
    "most_frequent_values_over_50_miles": top_values,
}
if result["row_count"] == 0:
    raise RuntimeError("Distance-tail profile measured zero rows")
Path("/workspace/results/phase3_distance_tail_profile.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result, indent=2))
spark.stop()
