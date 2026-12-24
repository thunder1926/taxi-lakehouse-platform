"""Health probe for Kafka, SeaweedFS S3, and the Iceberg REST API."""

import os
import sys
import urllib.request

import boto3
from kafka import KafkaAdminClient
from botocore.config import Config


def main() -> int:
    failures = []
    admin = None
    try:
        admin = KafkaAdminClient(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
                                 request_timeout_ms=2500, api_version_auto_timeout_ms=2500)
        admin.list_topics()
    except Exception as exc:
        failures.append(f"Kafka: {type(exc).__name__}: {exc}")
    finally:
        if admin is not None:
            admin.close()
    try:
        client = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
                              aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                              aws_secret_access_key=os.environ["S3_SECRET_KEY"],
                              region_name="us-east-1",
                              config=Config(s3={"addressing_style": "path"}, connect_timeout=2, read_timeout=2,
                                            retries={"max_attempts": 0}))
        client.list_buckets()
    except Exception as exc:
        failures.append(f"SeaweedFS S3: {type(exc).__name__}: {exc}")
    try:
        with urllib.request.urlopen("http://catalog:8181/v1/config", timeout=2) as response:
            if response.status != 200:
                failures.append(f"Iceberg catalog: HTTP {response.status}")
    except Exception as exc:
        failures.append(f"Iceberg catalog: {type(exc).__name__}: {exc}")
    if failures:
        print("; ".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
