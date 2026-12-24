"""SeaweedFS S3 smoke test; generated random payload is a multipart fixture."""
import hashlib
import json
import os
from pathlib import Path
import tempfile

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config


def load_env(path: Path) -> dict[str, str]:
    values = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        if line.strip() and not line.lstrip().startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


env = load_env(Path(__file__).resolve().parents[1] / ".env")
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:8333",
    region_name="us-east-1",
    aws_access_key_id=env["S3_ACCESS_KEY"],
    aws_secret_access_key=env["S3_SECRET_KEY"],
    config=Config(s3={"addressing_style": "path"}),
)
bucket = "phase0-smoke"
s3.create_bucket(Bucket=bucket)
s3.put_object(Bucket=bucket, Key="small/marker.txt", Body=b"SeaweedFS S3 smoke test\n")
small = s3.get_object(Bucket=bucket, Key="small/marker.txt")["Body"].read()

with tempfile.TemporaryDirectory(prefix="phase0-multipart-") as directory:
    source = Path(directory) / "multipart-fixture.bin"
    retrieved = Path(directory) / "multipart-retrieved.bin"
    block = os.urandom(1024 * 1024)
    with source.open("wb") as stream:
        for _ in range(60):
            stream.write(block)
    size = source.stat().st_size
    s3.upload_file(
        str(source), bucket, "large/multipart-fixture.bin",
        Config=TransferConfig(multipart_threshold=8 * 1024 * 1024,
                              multipart_chunksize=8 * 1024 * 1024,
                              max_concurrency=2),
    )
    s3.download_file(bucket, "large/multipart-fixture.bin", str(retrieved))
    large_hash = sha256(source)
    retrieved_hash = sha256(retrieved)
    listed = s3.list_objects_v2(Bucket=bucket)["Contents"]
    delete_result = s3.delete_objects(
        Bucket=bucket,
        Delete={"Objects": [{"Key": item["Key"]} for item in listed], "Quiet": False},
    )

s3.delete_bucket(Bucket=bucket)
print(json.dumps({
    "endpoint": "http://localhost:8333",
    "bucket_created": bucket,
    "small_object_put_get_equal": small == b"SeaweedFS S3 smoke test\n",
    "multipart_fixture_bytes": size,
    "multipart_fixture_greater_than_50_MiB": size > 50 * 1024 * 1024,
    "multipart_put_get_sha256_equal": large_hash == retrieved_hash,
    "listed_objects_before_batch_delete": [item["Key"] for item in listed],
    "deleted_objects_in_batch": [item["Key"] for item in delete_result.get("Deleted", [])],
    "bucket_deleted": True,
}, indent=2))
