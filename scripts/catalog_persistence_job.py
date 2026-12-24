"""Write/read the catalog's persistent table as part of the restart check."""

import json
import sys
from pyspark.sql import SparkSession


mode = sys.argv[1]
spark = (SparkSession.builder.appName(f"phase1-catalog-{mode}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.phase1", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.phase1.type", "rest")
         .config("spark.sql.catalog.phase1.uri", "http://catalog:8181")
         .config("spark.sql.catalog.phase1.warehouse", "s3://warehouse/")
         .config("spark.sql.catalog.phase1.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.phase1.s3.endpoint", "http://seaweedfs:8333")
         .config("spark.sql.catalog.phase1.s3.access-key-id", __import__("os").environ["AWS_ACCESS_KEY_ID"])
         .config("spark.sql.catalog.phase1.s3.secret-access-key", __import__("os").environ["AWS_SECRET_ACCESS_KEY"])
         .config("spark.sql.catalog.phase1.s3.path-style-access", "true")
         .config("spark.sql.catalog.phase1.s3.region", "us-east-1")
         .getOrCreate())
table = "phase1.default.catalog_persistence_smoke"
if mode == "write":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS phase1.default")
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.createDataFrame([(101, "alpha"), (202, "beta"), (303, "gamma")], "id INT, label STRING").writeTo(table).create()
rows = [(row.id, row.label) for row in spark.table(table).orderBy("id").collect()]
print(json.dumps({"mode": mode, "table": table, "rows": rows}))
assert rows == [(101, "alpha"), (202, "beta"), (303, "gamma")]
spark.stop()
