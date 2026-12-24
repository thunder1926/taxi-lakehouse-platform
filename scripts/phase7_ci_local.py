"""Run the Python-side CI commands in the Python 3.12 verification container."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(os.environ.get("CI_REPO_ROOT", "/workspace"))
ARTIFACTS = Path(os.environ.get("CI_ARTIFACTS", "/artifacts"))
ARTIFACTS.mkdir(parents=True, exist_ok=True)


def run(label: str, args: list[str], *, timeout: int = 600) -> dict:
    started = time.monotonic()
    output_path = ARTIFACTS / f"{label}.log"
    try:
        completed = subprocess.run(
            args,
            cwd=ROOT,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=timeout,
            env={
                **os.environ,
                "PYTHONPATH": f"{ROOT}:{ROOT / 'src'}",
                "DBT_HOST": "spark-thrift",
                "DBT_USER": "spark",
                "RUFF_CACHE_DIR": "/tmp/ruff_cache",
                "PYTEST_ADDOPTS": "-p no:cacheprovider",
                "DBT_LOG_PATH": "/tmp/dbt-logs",
            },
        )
        output = completed.stdout
        exit_code = completed.returncode
    except FileNotFoundError as exc:
        output = f"{type(exc).__name__}: {exc}\n"
        exit_code = 127
    output_path.write_text(output, encoding="utf-8")
    summary = next(
        (line.strip() for line in reversed(output.splitlines()) if " passed" in line or " failed" in line),
        None,
    )
    return {
        "label": label,
        "command": args,
        "exit_code": exit_code,
        "duration_seconds": round(time.monotonic() - started, 3),
        "summary_line": summary,
        "output_log": str(output_path),
    }


def main() -> int:
    commands = [
        run("install", [sys.executable, "-m", "pip", "install", "--disable-pip-version-check", "-r", "requirements-dev.txt"]),
        run("ruff", ["ruff", "check", "."]),
        run("unit_tests", [sys.executable, "-m", "pytest", "-q", "tests", "-m", "not integration"]),
        run("docs_links", [sys.executable, "-m", "pytest", "-q", "tests/test_docs_links.py"]),
        run("compose_references", [sys.executable, "-m", "pytest", "-q", "tests/test_compose_references.py"]),
        run("dbt_parse", ["dbt", "parse", "--project-dir", "dbt", "--profiles-dir", "dbt", "--target-path", "/tmp/dbt-target"]),
    ]
    unit_log = (ARTIFACTS / "unit_tests.log").read_text(encoding="utf-8")
    import re

    match = re.search(r"(\d+) passed(?:, (\d+) skipped)?(?:, (\d+) deselected)?", unit_log)
    parsed_tests = {
        "passed": int(match.group(1)) if match else None,
        "skipped": int(match.group(2) or 0) if match else None,
        "deselected_integration": int(match.group(3) or 0) if match else None,
        "integration_reason": "tests/test_dagster_assets.py is marked integration because it queries the live Dagster GraphQL endpoint (with a saved-result fallback).",
    }
    result = {
        "status": "passed" if all(item["exit_code"] == 0 for item in commands) else "failed",
        "python": sys.version,
        "container_image": "python:3.12",
        "commands": commands,
        "tests": parsed_tests,
        "compose_config": {
            "run_on_host": True,
            "command": "docker compose --env-file .env.example config -q",
            "note": "The Python verification container does not include the Docker CLI; Compose config is checked by the host Docker CLI separately, as in the GitHub Actions ubuntu-latest job.",
        },
    }
    (ARTIFACTS / "phase7_ci_local_python312.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": result["status"], "commands": [{"label": item["label"], "exit_code": item["exit_code"], "summary_line": item["summary_line"]} for item in commands], "tests": parsed_tests}, indent=2))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
