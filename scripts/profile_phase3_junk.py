"""Profile quality candidates from the complete real January TLC Bronze load."""

import json
import math
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    spark = SparkSession.builder.appName("phase3-junk-profile").getOrCreate()
    bronze = spark.table("phase1.bronze.taxi_trips_raw")
    zones = (spark.read.option("header", True).option("inferSchema", True)
             .csv("/workspace/dbt/seeds/taxi_zone_lookup.csv")
             .select(F.col("LocationID").cast("int").alias("location_id")).distinct())
    pickup = F.to_timestamp("tpep_pickup_datetime")
    dropoff = F.to_timestamp("tpep_dropoff_datetime")
    start = F.lit("2024-01-01 00:00:00").cast("timestamp")
    end = F.lit("2024-02-01 00:00:00").cast("timestamp")
    duration_seconds = F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)
    pickup_location = F.col("PULocationID").cast("int")
    dropoff_location = F.col("DOLocationID").cast("int")
    with_flags = (bronze.withColumn("pickup_ts", pickup).withColumn("dropoff_ts", dropoff)
                  .withColumn("pickup_location", pickup_location)
                  .withColumn("dropoff_location", dropoff_location)
                  .withColumn("duration_seconds", duration_seconds))
    pickup_ids = zones.select(F.col("location_id").alias("zone_pickup_id"))
    dropoff_ids = zones.select(F.col("location_id").alias("zone_dropoff_id"))
    profiled = (with_flags.join(F.broadcast(pickup_ids), with_flags.pickup_location == pickup_ids.zone_pickup_id, "left")
                .join(F.broadcast(dropoff_ids), with_flags.dropoff_location == dropoff_ids.zone_dropoff_id, "left"))
    base_counts = profiled.agg(
        F.count(F.lit(1)).alias("bronze_rows"),
        F.countDistinct("event_id").alias("distinct_event_ids"),
        F.sum(F.when(F.col("pickup_ts").isNull(), 1).otherwise(0)).alias("null_pickup_datetime"),
        F.sum(F.when(F.col("dropoff_ts").isNull(), 1).otherwise(0)).alias("null_dropoff_datetime"),
        F.sum(F.when(F.col("pickup_ts").isNotNull() & F.col("dropoff_ts").isNotNull() & (F.col("dropoff_ts") < F.col("pickup_ts")), 1).otherwise(0)).alias("dropoff_before_pickup"),
        F.sum(F.when(F.col("duration_seconds") > 24 * 3600, 1).otherwise(0)).alias("duration_over_24_hours"),
        F.sum(F.when(F.col("pickup_ts").isNotNull() & ((F.col("pickup_ts") < start) | (F.col("pickup_ts") >= end)), 1).otherwise(0)).alias("pickup_outside_january_2024"),
        F.sum(F.when(F.col("fare_amount") < 0, 1).otherwise(0)).alias("negative_fare_amount"),
        F.sum(F.when(F.col("total_amount") < 0, 1).otherwise(0)).alias("negative_total_amount"),
        F.sum(F.when(F.col("trip_distance") < 0, 1).otherwise(0)).alias("negative_trip_distance"),
        F.sum(F.when(F.col("trip_distance") == 0, 1).otherwise(0)).alias("zero_trip_distance"),
        F.sum(F.when(F.col("trip_distance") <= 0, 1).otherwise(0)).alias("nonpositive_trip_distance"),
        F.sum(F.when(F.col("passenger_count").isNull() | (F.col("passenger_count") == 0), 1).otherwise(0)).alias("null_or_zero_passenger_count"),
        F.sum(F.when(F.col("passenger_count") < 0, 1).otherwise(0)).alias("negative_passenger_count"),
        F.sum(F.when(F.col("pickup_location").isNull(), 1).otherwise(0)).alias("null_pickup_location_id"),
        F.sum(F.when(F.col("pickup_location").isNotNull() & F.col("zone_pickup_id").isNull(), 1).otherwise(0)).alias("pickup_location_missing_from_zone_lookup"),
        F.sum(F.when(F.col("dropoff_location").isNull(), 1).otherwise(0)).alias("null_dropoff_location_id"),
        F.sum(F.when(F.col("dropoff_location").isNotNull() & F.col("zone_dropoff_id").isNull(), 1).otherwise(0)).alias("dropoff_location_missing_from_zone_lookup"),
        F.sum(F.when(F.col("RatecodeID").isNull(), 1).otherwise(0)).alias("null_rate_code"),
        F.sum(F.when(F.col("RatecodeID").isNotNull() & ~F.col("RatecodeID").cast("bigint").isin(1, 2, 3, 4, 5, 6, 99), 1).otherwise(0)).alias("unsupported_rate_code"),
        F.sum(F.when(F.col("payment_type").isNull(), 1).otherwise(0)).alias("null_payment_type"),
        F.sum(F.when(F.col("payment_type").isNotNull() & ~F.col("payment_type").cast("bigint").isin(0, 1, 2, 3, 4, 5, 6), 1).otherwise(0)).alias("unsupported_payment_type"),
        F.sum(F.when(F.col("tip_amount") < 0, 1).otherwise(0)).alias("negative_tip_amount"),
        F.sum(F.when(F.col("tolls_amount") < 0, 1).otherwise(0)).alias("negative_tolls_amount"),
    ).first().asDict()
    if not base_counts["bronze_rows"]:
        raise RuntimeError("Bronze profile has zero rows")
    quantile_relative_error = 0.0001
    quantiles = bronze.approxQuantile("trip_distance", [0.0, 0.5, 0.9, 0.95, 0.99, 0.999, 1.0], quantile_relative_error)
    if not quantiles:
        raise RuntimeError("trip_distance quantile measurement collected zero samples")
    threshold = float(math.ceil(quantiles[5] * 4))
    if threshold <= 0:
        raise RuntimeError(f"Profile-derived absurd-distance threshold is not positive: p99.9={quantiles[5]}")
    absurd_count = bronze.where(F.col("trip_distance") > F.lit(threshold)).count()
    pickup_range = bronze.agg(F.min("tpep_pickup_datetime").alias("min"), F.max("tpep_pickup_datetime").alias("max")).first().asDict()
    result = {
        "status": "completed",
        "profiled_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "source": "phase1.bronze.taxi_trips_raw",
        "zone_lookup_source": "data/raw/taxi_zone_lookup.csv",
        "zone_lookup_distinct_ids": zones.count(),
        "counts": {key: int(value or 0) for key, value in base_counts.items()},
        "trip_distance_distribution_miles": {"quantiles": {str(label): float(value) for label, value in zip(["min", "p50", "p90", "p95", "p99", "p99_9", "max"], quantiles)}, "relative_error": quantile_relative_error},
        "absurd_trip_distance_rule": {"formula": "ceil(4 * observed p99.9 trip_distance)", "threshold_miles_exclusive": threshold, "affected_rows": absurd_count},
        "pickup_datetime_range": pickup_range,
    }
    output = Path("/workspace/results/phase3_junk_profile.json")
    output.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
