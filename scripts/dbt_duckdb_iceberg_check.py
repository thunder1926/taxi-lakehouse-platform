"""Record whether a real Iceberg bronze table is available for DuckDB probing."""

import importlib.metadata
import json
import subprocess
from pathlib import Path


RESULT = Path("results/dbt_duckdb_iceberg.json")


def main():
    docker = subprocess.run(["docker", "version"], capture_output=True, text=True)
    try:
        versions = {name: importlib.metadata.version(name) for name in ("dbt-duckdb", "duckdb")}
    except Exception as exc:
        versions = {"error": f"{type(exc).__name__}: {exc}"}
    engine_available = docker.returncode == 0 and "Server:" in docker.stdout
    result = {"status": "not_run", "installed_versions": versions,
              "target": "bronze Iceberg table through REST catalog and SeaweedFS",
              "read_test": "not_run", "write_test": "not_run",
              "dependency": "A catalog-backed bronze Iceberg table must first exist and Docker Engine must be available."}
    if not engine_available:
        result["status"] = "blocked"
        result["error"] = (docker.stdout + docker.stderr).strip()
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
