"""Profile duplicate Kafka coordinates in the Phase 3 Bronze verification failure."""

import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("phase3-duplicate-coordinate-diagnostic").getOrCreate()
bronze = spark.table("phase1.bronze.taxi_trips_raw")
duplicates = (
    bronze.groupBy("kafka_topic", "kafka_partition", "kafka_offset")
    .count()
    .where(F.col("count") > 1)
)
by_partition = [
    row.asDict()
    for row in duplicates.groupBy("kafka_partition")
    .agg(F.count("*").alias("duplicate_coordinate_count"),
         F.sum(F.col("count") - 1).alias("extra_rows"),
         F.min("kafka_offset").alias("first_duplicate_offset"),
         F.max("kafka_offset").alias("last_duplicate_offset"))
    .orderBy("kafka_partition").collect()
]
samples = [row.asDict() for row in duplicates.orderBy("kafka_partition", "kafka_offset").limit(20).collect()]
result = {
    "status": "completed",
    "bronze_row_count": bronze.count(),
    "duplicate_coordinate_groups": duplicates.count(),
    "extra_rows": duplicates.agg(F.sum(F.col("count") - 1).alias("n")).first()["n"] or 0,
    "by_partition": by_partition,
    "samples": samples,
}
Path("/workspace/results/phase3_duplicate_coordinates.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result, indent=2))
spark.stop()
