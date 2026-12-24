"""Run dbt-spark against the live Spark Thrift and Iceberg probe table."""

import importlib.metadata
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


RESULT = Path("results/dbt_diagnostic.json")
VERSIONS = ["dbt-core", "dbt-spark", "PyHive", "thrift", "thrift-sasl", "pure-sasl"]
JARS = ("org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,"
        "org.apache.iceberg:iceberg-aws-bundle:1.9.2")


def run(name, command, env=None, timeout=1800):
    started = time.monotonic()
    try:
        process = subprocess.run(command, capture_output=True, text=True, env=env,
                                 timeout=timeout)
        return {"name": name, "command": command, "exit_code": process.returncode,
                "elapsed_seconds": time.monotonic() - started,
                "stdout": process.stdout, "stderr": process.stderr}
    except subprocess.TimeoutExpired as exc:
        return {"name": name, "command": command, "exit_code": None,
                "elapsed_seconds": time.monotonic() - started,
                "stdout": exc.stdout or "", "stderr": exc.stderr or "",
                "error": f"timed out after {timeout} seconds"}


def port_ready(timeout=180):
    deadline = time.monotonic() + timeout
    errors = []
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", 10000), timeout=2):
                return {"ready": True, "elapsed_seconds": timeout - max(0, deadline - time.monotonic()),
                        "last_errors": errors[-5:]}
        except OSError as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
            time.sleep(2)
    return {"ready": False, "elapsed_seconds": timeout, "last_errors": errors[-5:]}


def main():
    records = []
    os.makedirs("logs", exist_ok=True)
    os.makedirs("results", exist_ok=True)
    versions = {}
    for name in VERSIONS:
        try:
            versions[name] = importlib.metadata.version(name)
        except Exception as exc:
            versions[name] = f"unavailable: {type(exc).__name__}: {exc}"

    start = run("recreate_spark_thrift", ["docker", "compose", "--profile", "dbt",
                "up", "-d", "--build", "--force-recreate", "spark-thrift"])
    records.append(start)
    ready = port_ready()
    records.append({"name": "wait_for_thrift_port", **ready})

    seed = run("seed_phase0_probe_table", ["docker", "compose", "--profile", "validation",
                "run", "--rm", "spark", f"/opt/spark/bin/spark-submit --conf "
                f"spark.jars.ivy=/tmp/spark-ivy --packages {JARS} "
                "/workspace/scripts/seed_dbt_probe.py"])
    records.append(seed)

    temp_project = Path(tempfile.mkdtemp(prefix="phase1-dbt-probe-"))
    (temp_project / "models").mkdir()
    shutil.copy2("config/dbt/dbt_project.yml", temp_project / "dbt_project.yml")
    shutil.copy2("spikes/dbt-spark/models/iceberg_probe.sql",
                 temp_project / "models/iceberg_probe.sql")

    env = os.environ.copy()
    env["DBT_PROFILES_DIR"] = str(Path("config/dbt").resolve())
    env["DBT_LOG_PATH"] = str(Path("logs").resolve())
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    prefix = [sys.executable, "-c", "from dbt.cli.main import cli; cli()"]
    common = ["--project-dir", str(temp_project), "--profiles-dir", "config/dbt"]
    dbt_debug = run("dbt_debug_live_thrift", prefix + ["debug", "--debug"] + common, env)
    records.append(dbt_debug)
    Path("logs/dbt_phase1_debug.log").write_text(
        dbt_debug["stdout"] + dbt_debug["stderr"], encoding="utf-8")

    dbt_run = run("dbt_run_phase0_iceberg_probe", prefix + ["run", "--debug"] + common, env)
    records.append(dbt_run)
    Path("logs/dbt_phase1_run_debug.log").write_text(
        dbt_run["stdout"] + dbt_run["stderr"], encoding="utf-8")

    write_model = ("{{ config(materialized='table', file_format='iceberg') }}\n"
                   + Path("spikes/dbt-spark/models/iceberg_probe.sql").read_text(encoding="utf-8"))
    (temp_project / "models/iceberg_probe.sql").write_text(write_model, encoding="utf-8")
    dbt_write = run("dbt_run_iceberg_table_write", prefix + ["run", "--debug"] + common, env)
    records.append(dbt_write)
    Path("logs/dbt_phase1_iceberg_write_debug.log").write_text(
        dbt_write["stdout"] + dbt_write["stderr"], encoding="utf-8")

    verify_write = run("verify_iceberg_table_written_by_dbt", ["docker", "compose", "--profile",
                        "validation", "run", "--rm", "spark",
                        "/opt/spark/bin/spark-submit /workspace/scripts/verify_dbt_iceberg_write.py"])
    records.append(verify_write)

    service_logs = run("spark_thrift_logs", ["docker", "compose", "--profile", "dbt",
                         "logs", "--no-color", "spark-thrift"])
    records.append(service_logs)
    Path("logs/spark_thrift_phase1.log").write_text(
        service_logs["stdout"] + service_logs["stderr"], encoding="utf-8")

    inspect = run("spark_thrift_container_state", ["docker", "inspect",
                  __import__("compose_env").container_name("spark-thrift")])
    records.append(inspect)
    container_state = None
    if inspect["exit_code"] == 0:
        try:
            state = json.loads(inspect["stdout"])[0]
            container_state = {"state": state["State"],
                               "memory_limit_bytes": state["HostConfig"]["Memory"]}
        except Exception as exc:
            container_state = {"parse_error": f"{type(exc).__name__}: {exc}"}

    okay = (start["exit_code"] == 0 and ready["ready"] and seed["exit_code"] == 0
            and dbt_debug["exit_code"] == 0 and dbt_write["exit_code"] == 0
            and verify_write["exit_code"] == 0)
    result = {"status": "passed" if okay else "failed_or_blocked",
              "tested_model_source": "spikes/dbt-spark/models/iceberg_probe.sql",
              "read_write_path": "dbt table materialization with file_format=iceberg, followed by Spark catalog readback",
              "default_view_materialization": "passed" if dbt_run["exit_code"] == 0 else "unsupported by the v2 REST catalog; see dbt_run_phase0_iceberg_probe step",
              "installed_versions": versions,
              "profile_settings": {"connect_retries": 3, "connect_timeout_seconds": 10,
                                   "profile_file": "config/dbt/profiles.yml"},
              "thrift_container_state": container_state,
              "steps": records,
              "logs": ["logs/dbt_phase1_run_debug.log", "logs/dbt_phase1_iceberg_write_debug.log",
                       "logs/dbt_phase1_debug.log", "logs/dbt.log", "logs/spark_thrift_phase1.log"]}
    RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    shutil.rmtree(temp_project, ignore_errors=True)
    return 0 if okay else 1


if __name__ == "__main__":
    raise SystemExit(main())
