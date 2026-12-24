"""Write observed versions of Phase 0 Python packages as JSON."""
import importlib.metadata
import json
from pathlib import Path
import sys

packages = [
    "boto3", "botocore", "s3transfer", "jmespath", "pyarrow",
    "dbt-core", "dbt-spark", "dbt-duckdb", "duckdb", "PyHive",
    "thrift", "thrift-sasl", "pure-sasl", "dagster", "dagster-webserver",
]
versions = {}
for package in packages:
    try:
        versions[package] = importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        versions[package] = None
result = {"python": sys.version, "packages": versions}
output = Path(__file__).resolve().parents[1] / "docs" / "python_versions.json"
output.write_text(json.dumps(result, indent=2), encoding="utf-8")
print(json.dumps(result, indent=2))
