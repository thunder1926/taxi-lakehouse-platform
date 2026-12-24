"""4.0c: Reload the full month into bronze (stream stopped while publishing,
then drain), verify bronze invariants, rebuild dbt, compare business
checksums against the phase4_baseline.json reference.

Saves results/phase4_full_month_reload.json.


Public export note: generated result/progress files are not bundled; see docs/PUBLISHING_NOTES.md."""

import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
import compose_env

ROOT = Path(__file__).resolve().parents[1]
RESULT_PATH = ROOT / "results/phase4_full_month_reload.json"
BASELINE_PATH = ROOT / "results/phase4_baseline.json"
TOPIC = "taxi.trips.raw"
KAFKA_CONTAINER = compose_env.container_name("kafka")
EXPECTED_ROWS = 2_964_624


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def call(command, *, env=None, timeout=1800, check=True):
    proc = subprocess.run(command, cwd=ROOT, env=env,
                          capture_output=True, text=True, timeout=timeout)
    item = {"command": command, "exit_code": proc.returncode,
            "stdout": proc.stdout[-8000:], "stderr": proc.stderr[-4000:]}
    if check and proc.returncode:
        raise RuntimeError(json.dumps(item, ensure_ascii=False))
    return item


def reset_topic(env):
    cmd = ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092"]
    listing = call(["docker", "exec", KAFKA_CONTAINER, *cmd, "--list"], env=env)
    if TOPIC in listing["stdout"].splitlines():
        call(["docker", "exec", KAFKA_CONTAINER, *cmd, "--delete",
              "--topic", TOPIC], env=env)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            listed = call(["docker", "exec", KAFKA_CONTAINER, *cmd, "--list"],
                          env=env)["stdout"].splitlines()
            if TOPIC not in listed:
                break
            time.sleep(2)
        else:
            raise RuntimeError("Kafka topic remained after 60-second delete poll")
    create_res = call(["docker", "exec", KAFKA_CONTAINER, *cmd, "--create",
                       "--topic", TOPIC, "--partitions", "3",
                       "--replication-factor", "1"], env=env)
    # Verify exactly 3 partitions and all end offsets are 0 before any producer starts
    offset_cmd = ["/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092",
                  "--topic", TOPIC, "--time", "-1"]
    raw = call(["docker", "exec", KAFKA_CONTAINER, *offset_cmd], env=env)["stdout"]
    offsets = {}
    for line in raw.splitlines():
        if f"{TOPIC}:" in line:
            parts = line.strip().split(":")
            if len(parts) >= 3:
                offsets[int(parts[1])] = int(parts[2])
    if len(offsets) != 3 or set(offsets.keys()) != {0, 1, 2}:
        raise RuntimeError(f"Expected 3 partitions (0, 1, 2) for {TOPIC}, observed: {offsets}")
    if any(offset != 0 for offset in offsets.values()):
        raise RuntimeError(f"Expected all 3 partition end offsets to be 0 for {TOPIC}, observed: {offsets}")
    return {"create": create_res, "verified_offsets": offsets}


def reset_checkpoint(env):
    call(["docker", "compose", "--profile", "ingest", "rm", "-f",
          "bronze-stream", "checkpoint-init"], env=env)
    # Dagster code and daemon mount this same checkpoint volume read-only.
    # Remove those containers before deleting the volume; their named Dagster
    # storage volume is separate and remains intact.
    call(["docker", "compose", "--profile", "orchestrate", "stop",
          "dagster-code", "dagster-daemon"], env=env, check=False)
    call(["docker", "compose", "--profile", "orchestrate", "rm", "-f",
          "dagster-code", "dagster-daemon"], env=env)
    volumes = call(["docker", "volume", "ls", "--format", "{{.Name}}"],
                   env=env)["stdout"].splitlines()
    for name in volumes:
        if name.endswith("_bronze-checkpoints") or name == "bronze-checkpoints":
            call(["docker", "volume", "rm", name], env=env)
    call(["docker", "compose", "--profile", "ingest", "run", "--rm",
          "checkpoint-init"], env=env)
    call(["docker", "compose", "--profile", "orchestrate", "up", "-d",
          "--wait", "--wait-timeout", "180", "dagster-code", "dagster-daemon"], env=env, timeout=240)


def main():
    import os
    env = os.environ.copy()
    result = {
        "status": "running",
        "started_at_utc": utc_now(),
        "expected_rows": EXPECTED_ROWS,
    }
    try:
        # 1. Load baseline
        if not BASELINE_PATH.exists():
            raise RuntimeError(
                f"Baseline file not found at {BASELINE_PATH}; run 4.0a first")
        baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8-sig"))
        if baseline.get("status") != "passed":
            raise RuntimeError(
                f"Baseline status is {baseline.get('status')!r}; "
                "resolve 4.0a before proceeding")
        result["baseline_path"] = str(BASELINE_PATH)

        # 2. Bring base stack up
        call(["docker", "compose", "up", "-d"], env=env)

        # 3. Stop stream, drop bronze tables, reset checkpoint, reset topic
        call(["docker", "compose", "--profile", "ingest", "stop", "bronze-stream"],
             env=env, check=False)
        call(["powershell", "-NoProfile", "-File",
              "scripts/run_spark_job.ps1", "scripts/reset_bronze_tables.py"],
             env=env, timeout=300)
        reset_checkpoint(env)
        reset_topic(env)
        result["reset_complete_at_utc"] = utc_now()

        # 4. Publish full month offline (stream stopped)
        result["publish_started_at_utc"] = utc_now()
        pub = call(
            ["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
             "--file", "/data/yellow_tripdata_2024-01.parquet",
             "--rate", "20000",
             "--start-row", "0", "--end-row", str(EXPECTED_ROWS),
             "--bootstrap-servers", "kafka:29092", "--topic", TOPIC],
            env=env, timeout=3600)
        result["publish_finished_at_utc"] = utc_now()
        # Extract producer JSON from stdout
        decoder = json.JSONDecoder()
        producer_json = None
        for i, ch in enumerate(pub["stdout"]):
            if ch != "{":
                continue
            try:
                val, _ = decoder.raw_decode(pub["stdout"][i:])
            except json.JSONDecodeError:
                continue
            if isinstance(val, dict) and "rows_sent" in val:
                producer_json = val
                break
        if producer_json is None:
            raise RuntimeError(
                f"producer returned no result JSON; tail={pub['stdout'][-2000:]!r}")
        if producer_json.get("rows_sent") != EXPECTED_ROWS:
            raise RuntimeError(
                f"producer rows_sent={producer_json.get('rows_sent')}, "
                f"expected {EXPECTED_ROWS}")
        result["producer"] = producer_json

        # 5. Drain: start stream and wait
        progress_path = ROOT / "results/phase4_full_month_progress.jsonl"
        if progress_path.exists():
            progress_path.unlink()
        stream_env = env.copy()
        stream_env["QUERY_PROGRESS_FILE"] = \
            "/workspace/results/phase4_full_month_progress.jsonl"
        result["drain_started_at_utc"] = utc_now()
        call(["docker", "compose", "--profile", "ingest", "up", "-d",
              "bronze-stream"], env=stream_env)
        # Wait for bronze count
        count_out = "/workspace/results/phase4_full_month_count.json"
        call(["powershell", "-NoProfile", "-File",
              "scripts/run_spark_job.ps1", "scripts/wait_bronze_count.py",
              "--expected", str(EXPECTED_ROWS),
              "--timeout", "3600",
              "--output", count_out],
             env=stream_env, timeout=4000)
        count_result = json.loads(
            (ROOT / "results/phase4_full_month_count.json")
            .read_text(encoding="utf-8-sig"))
        result["drain_finished_at_utc"] = utc_now()
        result["drain_elapsed_seconds"] = count_result.get("elapsed_seconds")
        result["count_wait"] = count_result
        if count_result.get("status") != "passed":
            raise RuntimeError(count_result.get("error", "Bronze count wait failed"))

        # 6. Stop stream before verify/dbt
        call(["docker", "compose", "--profile", "ingest", "stop",
              "--timeout", "90", "bronze-stream"], env=env, check=False)
        result["stream_stopped_at_utc"] = utc_now()

        # 7. Verify bronze invariants
        verify_out = "/workspace/results/phase4_full_month_reload.bronze_verify.json"
        call(["powershell", "-NoProfile", "-File",
              "scripts/run_spark_job.ps1", "scripts/verify_bronze.py",
              "--stage", "clean_rerun",
              "--expected-rows", str(EXPECTED_ROWS),
              "--expected-distinct-event-ids", str(EXPECTED_ROWS),
              "--expected-rejects", "0",
              "--source-start-row", "0",
              "--source-rows", str(EXPECTED_ROWS),
              "--sample-size", "200",
              "--standalone-result",
              "--result-file", verify_out],
             env=env, timeout=600)
        verify = json.loads(
            (ROOT / "results/phase4_full_month_reload.bronze_verify.json")
            .read_text(encoding="utf-8-sig"))
        result["bronze_invariants"] = verify
        if verify.get("status") != "passed":
            raise RuntimeError(
                f"Bronze invariants FAILED after full-month reload: "
                f"{json.dumps(verify, indent=2)[:2000]}")

        # 8. Step 4.0c.2: Back up silver_trips, silver_trips_quarantine, and fact_trips
        # into schema backup_phase4 before rebuilding
        result["backup_started_at_utc"] = utc_now()
        backup_out = "/workspace/results/phase4_backup_create.json"
        call(["powershell", "-NoProfile", "-File",
              "scripts/run_spark_job.ps1", "scripts/phase4_backup_helper.py",
              "backup", backup_out],
             env=env, timeout=600)
        backup_res = json.loads(
            (ROOT / "results/phase4_backup_create.json").read_text(encoding="utf-8-sig"))
        result["backup_result"] = backup_res
        result["backup_finished_at_utc"] = utc_now()
        if backup_res.get("status") != "passed":
            raise RuntimeError(f"Backup creation failed: {backup_res}")

        # 9. Step 4.0c.3: Rebuild the layers with dbt build --full-refresh
        result["dbt_build_started_at_utc"] = utc_now()
        dbt_result_name = "phase4_full_month_reload_dbt_build"
        dbt_result_path = ROOT / f"results/{dbt_result_name}.json"
        if dbt_result_path.exists():
            dbt_result_path.unlink()
        call(["powershell", "-NoProfile", "-File",
              "scripts/phase3_run_dbt_build.ps1",
              "-ResultName", dbt_result_name,
              "-FullRefresh"],
             env=env, timeout=4800)
        dbt_build = json.loads(dbt_result_path.read_text(encoding="utf-8-sig"))
        result["dbt_build"] = {
            "exit_code": dbt_build.get("dbt_build_exit_code"),
            "status": dbt_build.get("status"),
            "summary": dbt_build.get("dbt_summary"),
            "peak_memory_usage": dbt_build.get("memory_summary", {}).get("peak_memory_usage"),
        }
        result["dbt_build_finished_at_utc"] = utc_now()
        if dbt_build.get("dbt_build_exit_code") != 0:
            raise RuntimeError(
                f"dbt build exited {dbt_build.get('dbt_build_exit_code')}; "
                f"see logs/{dbt_result_name}.log")

        # 10. Step 4.0c.4: Capture new business checksums and compare to baseline
        new_checksums_out = "/workspace/results/phase4_full_month_reload_checksums.json"
        call(["powershell", "-NoProfile", "-File",
              "scripts/run_spark_job.ps1", "scripts/phase4_baseline.py",
              new_checksums_out],
             env=env, timeout=600)
        new = json.loads(
            (ROOT / "results/phase4_full_month_reload_checksums.json")
            .read_text(encoding="utf-8-sig"))
        result["new_checksums_path"] = "results/phase4_full_month_reload_checksums.json"

        # Compare
        comparison = {}
        all_match = True
        for name in ["silver_trips", "silver_trips_quarantine",
                     "fact_trips",
                     "mart_daily_revenue_by_borough",
                     "mart_hourly_demand_by_zone",
                     "mart_top_pickup_zones_daily"]:
            base_entry = baseline.get("tables", {}).get(name, {})
            new_entry = new.get("tables", {}).get(name, {})
            row_match = base_entry.get("row_count") == new_entry.get("row_count")
            hash_match = (base_entry.get("business_hash_sum") ==
                          new_entry.get("business_hash_sum"))
            match = row_match and hash_match
            all_match = all_match and match
            comparison[name] = {
                "baseline_row_count": base_entry.get("row_count"),
                "new_row_count": new_entry.get("row_count"),
                "row_count_match": row_match,
                "baseline_business_hash_sum": base_entry.get("business_hash_sum"),
                "new_business_hash_sum": new_entry.get("business_hash_sum"),
                "business_hash_match": hash_match,
                "match": match,
            }
        result["checksum_comparison"] = comparison
        result["all_checksums_match_baseline"] = all_match
        if not all_match:
            result["backup_dropped"] = False
            mismatches = [n for n, v in comparison.items() if not v["match"]]
            raise RuntimeError(
                f"Business checksums do NOT match baseline for: {mismatches}. "
                "Backups in backup_phase4 are retained for investigation. Stopping as instructed.")

        # If everything matches, drop backup_phase4 and record that
        drop_out = "/workspace/results/phase4_backup_drop.json"
        call(["powershell", "-NoProfile", "-File",
              "scripts/run_spark_job.ps1", "scripts/phase4_backup_helper.py",
              "drop", drop_out],
             env=env, timeout=600)
        drop_res = json.loads(
            (ROOT / "results/phase4_backup_drop.json").read_text(encoding="utf-8-sig"))
        result["backup_dropped"] = True
        result["backup_drop_result"] = drop_res
        result["status"] = "passed"

    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"

    result["finished_at_utc"] = utc_now()
    RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
