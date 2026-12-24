"""Create and read an Iceberg table locally or through REST + S3."""
import os
import sys

from pyspark.sql import SparkSession

mode = sys.argv[1] if len(sys.argv) > 1 else "local"
builder = (
    SparkSession.builder.appName(f"phase0-iceberg-{mode}")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.phase0", "org.apache.iceberg.spark.SparkCatalog")
)
if mode == "local":
    builder = builder.config("spark.sql.catalog.phase0.type", "hadoop").config(
        "spark.sql.catalog.phase0.warehouse", "file:/tmp/iceberg-warehouse/local"
    )
elif mode == "rest":
    builder = (
        builder.config("spark.sql.catalog.phase0.type", "rest")
        .config("spark.sql.catalog.phase0.uri", "http://catalog:8181")
        .config("spark.sql.catalog.phase0.warehouse", "s3://warehouse/")
        .config("spark.sql.catalog.phase0.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.phase0.s3.endpoint", "http://seaweedfs:8333")
        .config("spark.sql.catalog.phase0.s3.access-key-id", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.sql.catalog.phase0.s3.secret-access-key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.sql.catalog.phase0.s3.path-style-access", "true")
        .config("spark.sql.catalog.phase0.s3.region", "us-east-1")
    )
else:
    raise ValueError(f"Unknown mode: {mode}")

spark = builder.getOrCreate()
if mode == "local":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS phase0.phase0")
else:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS phase0.phase0")
table = f"phase0.phase0.{mode}_smoke"
spark.sql(f"DROP TABLE IF EXISTS {table}")
spark.createDataFrame([(1, "one"), (2, "two"), (3, "three")], "id INT, label STRING").writeTo(
    table
).create()
rows = spark.table(table).orderBy("id").collect()
print(f"mode={mode} table={table} count={len(rows)} rows={rows}")
assert [(row.id, row.label) for row in rows] == [(1, "one"), (2, "two"), (3, "three")]
spark.stop()
