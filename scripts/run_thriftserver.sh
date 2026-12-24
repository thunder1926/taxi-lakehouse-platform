#!/usr/bin/env bash
set -euo pipefail

exec /opt/spark/bin/spark-submit \
  --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 \
  --master 'local[2]' \
  --conf spark.jars.ivy=/tmp/spark-ivy \
  --conf spark.sql.catalog.phase1=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.phase1.type=rest \
  --conf spark.sql.catalog.phase1.uri=http://catalog:8181 \
  --conf spark.sql.catalog.phase1.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.phase1.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.phase1.s3.endpoint=http://seaweedfs:8333 \
  --conf spark.sql.catalog.phase1.s3.path-style-access=true \
  --conf spark.sql.catalog.phase1.s3.region=us-east-1 \
  --conf spark.sql.catalog.phase0=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.phase0.type=rest \
  --conf spark.sql.catalog.phase0.uri=http://catalog:8181 \
  --conf spark.sql.catalog.phase0.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.phase0.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.phase0.s3.endpoint=http://seaweedfs:8333 \
  --conf spark.sql.catalog.phase0.s3.path-style-access=true \
  --conf spark.sql.catalog.phase0.s3.region=us-east-1 \
  --conf spark.sql.defaultCatalog=phase1 \
  --hiveconf hive.server2.thrift.bind.host=0.0.0.0 \
  --hiveconf hive.server2.thrift.port=10000 \
  --hiveconf hive.server2.enable.doAs=false
