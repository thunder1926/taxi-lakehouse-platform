"""Drop only this phase's Bronze tables so a controlled replay can start clean."""

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("reset-phase2-bronze").getOrCreate()
spark.sql("DROP TABLE IF EXISTS phase1.bronze.taxi_trips_raw PURGE")
spark.sql("DROP TABLE IF EXISTS phase1.bronze.taxi_trips_rejects PURGE")
spark.stop()
