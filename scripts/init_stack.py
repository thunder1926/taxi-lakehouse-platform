"""Idempotently create the warehouse bucket, raw trips topic, and Iceberg namespaces."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from collections.abc import Callable

import boto3
from botocore.config import Config
from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

TOPIC = "taxi.trips.raw"
PARTITIONS = 3
REPLICATION_FACTOR = 1
BUCKET = "warehouse"
CATALOG_URI = os.getenv("CATALOG_URI", "http://catalog:8181")
ICEBERG_NAMESPACES: tuple[str, ...] = ("default", "bronze", "staging", "silver", "gold")


def ensure_bucket(s3_client, bucket: str = BUCKET) -> bool:
    """Create the S3 bucket if missing. Returns True if created, False if already present."""
    bucket_names = {item["Name"] for item in s3_client.list_buckets().get("Buckets", [])}
    if bucket in bucket_names:
        return False
    s3_client.create_bucket(Bucket=bucket)
    return True


def ensure_topic(
    admin_client,
    topic: str = TOPIC,
    partitions: int = PARTITIONS,
    replication_factor: int = REPLICATION_FACTOR,
) -> bool:
    """Create the Kafka topic if missing and validate its partition/replication config."""
    created = False
    try:
        admin_client.create_topics(
            [NewTopic(topic, num_partitions=partitions, replication_factor=replication_factor)],
            validate_only=False,
        )
        created = True
    except TopicAlreadyExistsError:
        pass
    description = admin_client.describe_topics([topic])[0]
    if len(description["partitions"]) != partitions:
        raise RuntimeError(
            f"{topic} exists with {len(description['partitions'])} partitions; expected {partitions}"
        )
    replication = {len(partition["replicas"]) for partition in description["partitions"]}
    if replication != {replication_factor}:
        raise RuntimeError(
            f"{topic} replication factors are {sorted(replication)}; expected {replication_factor}"
        )
    return created


def ensure_namespace(
    namespace: str,
    catalog_uri: str = CATALOG_URI,
    *,
    opener: Callable[..., object] = urllib.request.urlopen,
) -> str:
    """Idempotently create an Iceberg REST namespace.

    Returns 'created' on HTTP 200/204, 'exists' on HTTP 409 (already exists).
    Raises RuntimeError on any other HTTP error.
    """
    url = f"{catalog_uri.rstrip('/')}/v1/namespaces"
    payload = json.dumps({"namespace": [namespace]}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with opener(req, timeout=15) as resp:
            status = getattr(resp, "status", 200)
            if status in (200, 201, 204):
                return "created"
            raise RuntimeError(f"Unexpected HTTP {status} creating namespace '{namespace}'")
    except urllib.error.HTTPError as exc:
        if exc.code == 409:
            return "exists"
        body = ""
        try:
            body = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        raise RuntimeError(
            f"Failed to create namespace '{namespace}': HTTP {exc.code} {body}".strip()
        ) from exc


def ensure_namespaces(
    namespaces: tuple[str, ...] = ICEBERG_NAMESPACES,
    catalog_uri: str = CATALOG_URI,
    *,
    opener: Callable[..., object] = urllib.request.urlopen,
) -> dict[str, str]:
    """Ensure all required Iceberg REST namespaces exist."""
    return {ns: ensure_namespace(ns, catalog_uri, opener=opener) for ns in namespaces}


def main() -> int:
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    bucket_created = ensure_bucket(s3, BUCKET)

    admin = KafkaAdminClient(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        client_id="phase1-init",
    )
    try:
        topic_created = ensure_topic(admin, TOPIC, PARTITIONS, REPLICATION_FACTOR)
    finally:
        admin.close()

    namespaces = ensure_namespaces(ICEBERG_NAMESPACES, os.getenv("CATALOG_URI", CATALOG_URI))

    print(
        json.dumps(
            {
                "bucket": BUCKET,
                "bucket_created": bucket_created,
                "topic": TOPIC,
                "topic_created": topic_created,
                "partitions": PARTITIONS,
                "replication_factor": REPLICATION_FACTOR,
                "namespaces": namespaces,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
