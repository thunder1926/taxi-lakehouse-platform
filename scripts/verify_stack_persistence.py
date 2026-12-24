"""Verify bucket object and Kafka topic persist across down, and volumes wipe."""

import json
import os
import subprocess
from pathlib import Path

import boto3
from botocore.config import Config
from kafka import KafkaAdminClient
from botocore.exceptions import ClientError


RESULT = Path("results/stack_persistence.json")
MARKER = "phase1-volume-check/persistence-marker.txt"
CONTENT = b"phase1 named-volume persistence marker\n"


def load_env_file():
    env_path = Path(".env")
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.strip() and not line.lstrip().startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def run(args):
    p = subprocess.run(args, capture_output=True, text=True)
    return {"command": args, "returncode": p.returncode, "stdout": p.stdout, "stderr": p.stderr}


def clients():
    s3 = boto3.client("s3", endpoint_url="http://localhost:8333",
                      aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                      aws_secret_access_key=os.environ["S3_SECRET_KEY"], region_name="us-east-1",
                      config=Config(s3={"addressing_style": "path"}))
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092", client_id="phase1-volume-check")
    return s3, admin


def main():
    result = {"status": "blocked", "steps": []}
    load_env_file()
    docker_version = run(["docker", "version"])
    result["steps"].append(docker_version)
    if docker_version["returncode"] or "Server:" not in docker_version["stdout"]:
        result["error"] = f"Docker gate failed: {(docker_version['stdout'] + docker_version['stderr']).strip()}"
        RESULT.parent.mkdir(parents=True, exist_ok=True)
        RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
        return 1
    try:
        s3, admin = clients()
        s3.put_object(Bucket="warehouse", Key=MARKER, Body=CONTENT)
        topics_before = set(admin.list_topics())
        if "taxi.trips.raw" not in topics_before:
            raise RuntimeError("taxi.trips.raw missing before restart")
        admin.close()
        down = run(["docker", "compose", "down"])
        result["steps"].append(down)
        if down["returncode"]:
            raise RuntimeError(f"docker compose down failed: {down['stderr'].strip()}")
        up = run(["docker", "compose", "up", "-d"])
        result["steps"].append(up)
        if up["returncode"]:
            raise RuntimeError(f"docker compose up failed: {up['stderr'].strip()}")
        init_first = run(["docker", "compose", "run", "--rm", "init"])
        result["steps"].append(init_first)
        init_second = run(["docker", "compose", "run", "--rm", "init"])
        result["steps"].append(init_second)
        if init_first["returncode"] or init_second["returncode"]:
            raise RuntimeError(f"idempotent init reruns failed: first={init_first['stderr'].strip()} second={init_second['stderr'].strip()}")
        s3, admin = clients()
        preserved_object = s3.get_object(Bucket="warehouse", Key=MARKER)["Body"].read() == CONTENT
        preserved_topic = "taxi.trips.raw" in admin.list_topics()
        admin.close()
        if not preserved_object or not preserved_topic:
            raise RuntimeError(f"down/up persistence failed: object={preserved_object} topic={preserved_topic}")
        down_v = run(["docker", "compose", "down", "-v"])
        result["steps"].append(down_v)
        if down_v["returncode"]:
            raise RuntimeError(f"docker compose down -v failed: {down_v['stderr'].strip()}")
        kafka_only = run(["docker", "compose", "up", "-d", "kafka"])
        result["steps"].append(kafka_only)
        if kafka_only["returncode"]:
            raise RuntimeError(f"Kafka-only up after down -v failed: {kafka_only['stderr'].strip()}")
        import time
        deadline = time.monotonic() + 60
        last_error = None
        while time.monotonic() < deadline:
            try:
                admin = KafkaAdminClient(bootstrap_servers="localhost:9092", client_id="phase1-volume-check-fresh")
                fresh_topics = set(admin.list_topics())
                admin.close()
                last_error = None
                break
            except Exception as exc:
                last_error = exc
                time.sleep(2)
        if last_error is not None:
            raise RuntimeError(f"Kafka did not become available after volume wipe: {type(last_error).__name__}: {last_error}")
        topic_wiped = "taxi.trips.raw" not in fresh_topics
        if not topic_wiped:
            raise RuntimeError("down -v did not wipe taxi.trips.raw before the initializer recreated it")
        down_kafka = run(["docker", "compose", "down"])
        result["steps"].append(down_kafka)
        if down_kafka["returncode"]:
            raise RuntimeError(f"docker compose down after topic wipe check failed: {down_kafka['stderr'].strip()}")
        up_fresh = run(["docker", "compose", "up", "-d"])
        result["steps"].append(up_fresh)
        if up_fresh["returncode"]:
            raise RuntimeError(f"docker compose up after down -v failed: {up_fresh['stderr'].strip()}")
        import time
        deadline = time.monotonic() + 90
        topic_recreated_by_init = False
        bucket_recreated_by_init = False
        last_init = None
        while time.monotonic() < deadline:
            ready = run(["docker", "compose", "ps", "--status", "running", "readiness"])
            last_init = run(["docker", "compose", "ps", "--all", "--format", "json", "init"])
            try:
                s3, admin = clients()
                topic_recreated_by_init = "taxi.trips.raw" in admin.list_topics()
                buckets = {item["Name"] for item in s3.list_buckets()["Buckets"]}
                bucket_recreated_by_init = "warehouse" in buckets
                admin.close()
                if ready["returncode"] == 0 and topic_recreated_by_init and bucket_recreated_by_init:
                    break
            except Exception:
                pass
            time.sleep(2)
        if not topic_recreated_by_init or not bucket_recreated_by_init:
            raise RuntimeError(f"post-wipe init did not recreate topic/bucket within 90s: topic={topic_recreated_by_init} bucket={bucket_recreated_by_init} readiness={ready} init={last_init}")
        s3, admin = clients()
        try:
            s3.head_object(Bucket="warehouse", Key=MARKER)
            object_wiped = False
        except ClientError as exc:
            object_wiped = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404
        admin.close()
        if not object_wiped:
            raise RuntimeError("down -v did not wipe the bucket marker object")
        result.update({"status": "passed", "bucket_recreated_by_init": bucket_recreated_by_init,
                       "marker_object_preserved_on_down_up": preserved_object,
                       "topic_preserved_on_down_up": preserved_topic,
                       "marker_object_wiped_on_down_v": object_wiped,
                       "topic_wiped_on_down_v_before_init": topic_wiped,
                       "topic_recreated_by_init_after_down_v": topic_recreated_by_init,
                       "topic_partitions_wiped_then_recreated_by_init": topic_recreated_by_init and topic_wiped})
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
