"""Verify the dbt-spark model materialized as a catalog-backed Iceberg table."""

import json
import os
from pyspark.sql import SparkSession


spark = (SparkSession.builder.appName("phase1-verify-dbt-iceberg-write")
         .config("spark.sql.catalog.phase1", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.phase1.type", "rest")
         .config("spark.sql.catalog.phase1.uri", "http://catalog:8181")
         .config("spark.sql.catalog.phase1.warehouse", "s3://warehouse/")
         .config("spark.sql.catalog.phase1.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.phase1.s3.endpoint", "http://seaweedfs:8333")
         .config("spark.sql.catalog.phase1.s3.access-key-id", os.environ["AWS_ACCESS_KEY_ID"])
         .config("spark.sql.catalog.phase1.s3.secret-access-key", os.environ["AWS_SECRET_ACCESS_KEY"])
         .config("spark.sql.catalog.phase1.s3.path-style-access", "true")
         .config("spark.sql.catalog.phase1.s3.region", "us-east-1")
         .getOrCreate())

table = "phase1.default.iceberg_probe"
rows = [(row.id, row.label) for row in spark.table(table).orderBy("id").collect()]
print(json.dumps({"table": table, "rows": rows}))
assert rows == [(101, "alpha"), (202, "beta"), (303, "gamma")]
spark.stop()
