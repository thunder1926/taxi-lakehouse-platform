"""Verify named Kafka checkpoint survives removal and recreation of ingest services."""

import json
import subprocess
import sys
from pathlib import Path

from run_phase2_restart_check import extract_producer, wait_until_caught_up


def command(args):
    return subprocess.run(args, capture_output=True, text=True)


def main():
    result = {"status": "running", "down_command": "docker compose --profile ingest down",
              "up_commands": ["docker compose up -d", "docker compose --profile ingest up -d bronze-stream"],
              "checkpoint_volume": __import__("compose_env").volume_name("bronze-checkpoints")}
    try:
        old = command(["docker", "inspect", __import__("compose_env").container_name("bronze-stream"), "--format", "{{.Id}}"])
        result["old_container_id"] = old.stdout.strip()
        if old.returncode:
            raise RuntimeError(f"could not inspect old stream container: {old.stderr.strip()}")
        down = command(["docker", "compose", "--profile", "ingest", "down"])
        result["down_exit_code"] = down.returncode
        result["down_stdout"] = down.stdout.strip()
        result["down_stderr"] = down.stderr.strip()
        if down.returncode:
            raise RuntimeError(f"profile down failed: {down.stderr.strip()}")
        volume = command(["docker", "volume", "inspect", __import__("compose_env").volume_name("bronze-checkpoints"), "--format", "{{.Name}}"])
        result["volume_after_down"] = volume.stdout.strip()
        result["volume_inspect_exit_code"] = volume.returncode
        if volume.returncode:
            raise RuntimeError(f"named checkpoint volume did not survive down: {volume.stderr.strip()}")
        base_up = command(["docker", "compose", "up", "-d"])
        result["base_up_exit_code"] = base_up.returncode
        result["base_up_stdout"] = base_up.stdout.strip()
        result["base_up_stderr"] = base_up.stderr.strip()
        if base_up.returncode:
            raise RuntimeError(f"base up failed: {base_up.stderr.strip()}")
        ingest_up = command(["docker", "compose", "--profile", "ingest", "up", "-d", "bronze-stream"])
        result["ingest_up_exit_code"] = ingest_up.returncode
        result["ingest_up_stdout"] = ingest_up.stdout.strip()
        result["ingest_up_stderr"] = ingest_up.stderr.strip()
        if ingest_up.returncode:
            raise RuntimeError(f"ingest up failed: {ingest_up.stderr.strip()}")
        new = command(["docker", "inspect", __import__("compose_env").container_name("bronze-stream"), "--format", "{{.Id}}"])
        result["new_container_id"] = new.stdout.strip()
        result["container_recreated"] = new.returncode == 0 and new.stdout.strip() != result["old_container_id"]
        if not result["container_recreated"]:
            raise RuntimeError("bronze-stream container ID did not change after compose down/up")
        publish = command(["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
            "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", "5000", "--max-rows", "1",
            "--start-row", "100001", "--end-row", "100002", "--bootstrap-servers", "kafka:29092",
            "--topic", "taxi.trips.raw"])
        result["checkpoint_marker_publish_exit_code"] = publish.returncode
        if publish.returncode:
            raise RuntimeError(f"checkpoint marker producer failed: {publish.stderr[-2000:]}")
        result["checkpoint_marker_producer"] = extract_producer(publish.stdout)
        result["caught_up"] = wait_until_caught_up()
        if result["caught_up"]["status"] != "passed":
            raise RuntimeError(result["caught_up"]["error"])
        verify = command(["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1",
            "scripts/verify_bronze.py", "--stage", "checkpoint_compose_restart", "--expected-rows", "400002",
            "--expected-distinct-event-ids", "100002", "--expected-rejects", "0",
            "--source-start-row", "0", "--source-rows", "100000"])
        result["verification_exit_code"] = verify.returncode
        if verify.returncode:
            raise RuntimeError(f"checkpoint invariant verifier failed: stdout={verify.stdout[-2000:]} stderr={verify.stderr[-2000:]}")
        result["invariants"] = json.loads(Path("results/phase2_bronze_verification.json").read_text(encoding="utf-8"))["stages"]["checkpoint_compose_restart"]
        result["status"] = "passed"
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    path = Path("results/phase2_restart_check.json")
    prior = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"checks": []}
    prior["checkpoint_compose_down_up"] = result
    prior["status"] = "passed" if result["status"] == "passed" and all(
        check.get("invariant_result", {}).get("status") == "passed" for check in prior.get("checks", [])
    ) else "failed"
    path.write_text(json.dumps(prior, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
