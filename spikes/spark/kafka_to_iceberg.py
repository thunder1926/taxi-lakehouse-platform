"""Consume a finite Kafka batch with Structured Streaming into Iceberg."""
import os
from pyspark.sql import SparkSession

packages = os.environ.get("PHASE0_SPARK_PACKAGES", "")
spark = (
    SparkSession.builder.appName("phase0-kafka-to-iceberg")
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
    .config("spark.sql.catalog.phase0.client.region", "us-east-1")
    .getOrCreate()
)

table = "phase0.phase0.kafka_stream"
spark.sql(f"DROP TABLE IF EXISTS {table}")
spark.sql(f"""CREATE TABLE {table} (
    topic STRING, kafka_partition INT, offset BIGINT, kafka_timestamp TIMESTAMP, value STRING
) USING iceberg""")
events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "phase0-stream")
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr("topic", "partition as kafka_partition", "offset", "timestamp as kafka_timestamp", "CAST(value AS STRING) as value")
)
query = (
    events.writeStream.format("iceberg")
    .outputMode("append")
    .option("checkpointLocation", "/tmp/phase0-kafka-iceberg-checkpoint")
    .trigger(availableNow=True)
    .toTable(table)
)
query.awaitTermination()
rows = spark.table(table).orderBy("offset").collect()
print(f"table={table} count={len(rows)} values={[row.value for row in rows]}")
assert len(rows) == 10
spark.stop()
