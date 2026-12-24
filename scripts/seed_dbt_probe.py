"""Create the Phase 0 dbt probe's source table in the Phase 1 catalog."""

import os
from pyspark.sql import SparkSession


spark = (SparkSession.builder.appName("phase1-seed-dbt-probe")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.phase0", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.phase0.type", "rest")
         .config("spark.sql.catalog.phase0.uri", "http://catalog:8181")
         .config("spark.sql.catalog.phase0.warehouse", "s3://warehouse/")
         .config("spark.sql.catalog.phase0.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.phase0.s3.endpoint", "http://seaweedfs:8333")
         .config("spark.sql.catalog.phase0.s3.access-key-id", os.environ["AWS_ACCESS_KEY_ID"])
         .config("spark.sql.catalog.phase0.s3.secret-access-key", os.environ["AWS_SECRET_ACCESS_KEY"])
         .config("spark.sql.catalog.phase0.s3.path-style-access", "true")
         .config("spark.sql.catalog.phase0.s3.region", "us-east-1")
         .getOrCreate())

table = "phase0.phase0.rest_smoke"
spark.sql("CREATE NAMESPACE IF NOT EXISTS phase0.phase0")
spark.sql(f"DROP TABLE IF EXISTS {table}")
spark.createDataFrame([(101, "alpha"), (202, "beta"), (303, "gamma")],
                      "id INT, label STRING").writeTo(table).create()
print(spark.table(table).orderBy("id").toJSON().collect())
spark.stop()
