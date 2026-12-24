"""Run an isolated Phase 2 Bronze/rejects clean-room verification.

Public export note: generated result/progress files are not bundled; see docs/PUBLISHING_NOTES.md."""

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
import compose_env

ROOT = Path(__file__).resolve().parents[1]
RESULT = ROOT / "results/phase3_cleanroom_invariants.json"
PROGRESS = ROOT / "results/phase3_cleanroom_progress.jsonl"
INJECTION = ROOT / "results/phase3_malformed_injection.json"
VERIFY = ROOT / "results/phase3_cleanroom_bronze_verification.json"
TOPIC = "taxi.trips.raw"
STREAM = compose_env.container_name("bronze-stream")
KAFKA = compose_env.container_name("kafka")


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def run(command, *, timeout=900, env=None):
    proc = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=timeout, env=env)
    if proc.returncode:
        raise RuntimeError(json.dumps({"command": command, "exit_code": proc.returncode,
                                       "stdout": proc.stdout, "stderr": proc.stderr}, ensure_ascii=False))
    return {"command": command, "exit_code": proc.returncode, "stdout": proc.stdout, "stderr": proc.stderr}


def parse_json_from_text(text):
    decoder = json.JSONDecoder()
    for i, char in enumerate(text):
        if char != "{":
            continue
        try:
            value, _ = decoder.raw_decode(text[i:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "rows_sent" in value:
            return value
    raise RuntimeError(f"producer emitted no result JSON; stdout tail={text[-2000:]!r}")


def kafka_offsets():
    consumer = KafkaConsumer(bootstrap_servers="localhost:9092", enable_auto_commit=False,
                             request_timeout_ms=10000, api_version_auto_timeout_ms=10000)
    partitions = [TopicPartition(TOPIC, p) for p in sorted(consumer.partitions_for_topic(TOPIC) or [])]
    result = {str(tp.partition): int(offset) for tp, offset in consumer.end_offsets(partitions).items()}
    consumer.close()
    return result


def wait_progress(target, *, timeout=600):
    deadline = time.monotonic() + timeout
    observations = []
    while time.monotonic() < deadline:
        ends = kafka_offsets()
        latest = None
        if PROGRESS.exists():
            for line in PROGRESS.read_text(encoding="utf-8").splitlines():
                try:
                    latest = json.loads(line)
                except json.JSONDecodeError:
                    continue
        source_offsets = {}
        if latest:
            source_offsets = latest.get("sources", [{}])[0].get("endOffset", {}).get(TOPIC, {})
        progress_ready = all(p in source_offsets for p in ends)
        lag = {p: max(0, int(ends[p]) - int(source_offsets.get(p, ends[p]))) for p in ends}
        observations.append({"at_utc": utc_now(), "end_offsets": ends,
                             "processed_offsets": source_offsets, "lag_by_partition": lag})
        if progress_ready and all(ends.get(p, 0) >= int(value) and lag.get(p, 0) == 0 for p, value in target.items()):
            return {"status": "passed", "observations": observations, "final_offsets": ends}
        time.sleep(2)
    return {"status": "failed", "error": "Spark progress did not reach Kafka end offsets within 600 seconds",
            "observations": observations}


def save(result):
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


def main():
    result = {"status": "running", "run_started_at_utc": utc_now(),
              "scope": "This clean-room run only; no prior Phase 2 stages are merged.",
              "steps": {}, "invariant_checks": None}
    version = subprocess.run(["docker", "version"], cwd=ROOT, capture_output=True, text=True)
    docker_text = version.stdout + version.stderr
    result["steps"]["docker_gate"] = {"exit_code": version.returncode, "stdout": version.stdout,
                                      "stderr": version.stderr}
    if version.returncode or "Server:" not in version.stdout:
        result.update({"status": "blocked", "error": docker_text.strip(),
                       "blocked_at": "docker_gate", "run_finished_at_utc": utc_now()})
        save(result)
        print(json.dumps(result, indent=2))
        return 2

    try:
        env = os.environ.copy()
        env["QUERY_PROGRESS_FILE"] = "/workspace/results/phase3_cleanroom_progress.jsonl"
        if PROGRESS.exists():
            PROGRESS.unlink()
        result["steps"]["stop_ingest_and_base_stack"] = run(["docker", "compose", "--profile", "ingest", "down"], env=env)
        result["steps"]["start_base_stack"] = run(["docker", "compose", "up", "-d"], env=env)
        run(["docker", "compose", "exec", "-T", "readiness", "python", "/app/scripts/check_ready.py"], timeout=120, env=env)
        result["steps"]["drop_bronze_and_rejects"] = run(
            ["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1", "scripts/reset_bronze_tables.py"], env=env)

        volume_list = run(["docker", "volume", "ls", "--format", "{{.Name}}"], env=env)["stdout"].splitlines()
        checkpoints = [name for name in volume_list if name.endswith("_bronze-checkpoints") or name == "bronze-checkpoints"]
        result["steps"]["checkpoint_volume_names"] = checkpoints
        for volume in checkpoints:
            run(["docker", "volume", "rm", volume], env=env)

        topic_cmd = ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092"]
        deleted = run(["docker", "exec", KAFKA, *topic_cmd, "--delete", "--topic", TOPIC], env=env)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            listed = run(["docker", "exec", KAFKA, *topic_cmd, "--list"], env=env)["stdout"].splitlines()
            if TOPIC not in listed:
                break
            time.sleep(1)
        else:
            raise RuntimeError(f"Kafka topic {TOPIC} remained present after delete")
        created = run(["docker", "exec", KAFKA, *topic_cmd, "--create", "--topic", TOPIC,
                       "--partitions", "3", "--replication-factor", "1"], env=env)
        result["steps"]["topic_reset"] = {"delete": deleted, "create": created, "partitions": 3}
        run(["docker", "compose", "--profile", "ingest", "run", "--rm", "checkpoint-init"], env=env)

        stream_env = env.copy()
        stream_env["QUERY_PROGRESS_FILE"] = "/workspace/results/phase3_cleanroom_progress.jsonl"
        result["steps"]["start_stream"] = run(["docker", "compose", "--profile", "ingest", "up", "-d", "bronze-stream"], env=stream_env)
        start_offsets = kafka_offsets()
        producer_cmd = ["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
                        "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", "5000",
                        "--max-rows", "100000", "--start-row", "0", "--end-row", "100000",
                        "--bootstrap-servers", "kafka:29092", "--topic", TOPIC]
        producer_run = run(producer_cmd, timeout=900, env=env)
        producer = parse_json_from_text(producer_run["stdout"])
        after_real = kafka_offsets()
        real_delta = sum(after_real[p] - start_offsets[p] for p in after_real)
        result["steps"]["real_replay"] = {"producer": producer, "start_offsets": start_offsets,
                                          "end_offsets": after_real, "kafka_offset_delta": real_delta}
        if producer.get("rows_sent") != 100000 or real_delta != 100000:
            raise RuntimeError(f"real replay mismatch: producer rows={producer.get('rows_sent')}, Kafka delta={real_delta}, expected=100000")
        real_catchup = wait_progress(after_real)
        result["steps"]["real_replay_catchup"] = real_catchup
        if real_catchup["status"] != "passed":
            raise RuntimeError(real_catchup.get("error", "real replay catch-up failed"))

        injection_run = run([sys.executable, "scripts/inject_malformed.py", "--result-file", str(INJECTION)], env=env)
        injection = json.loads(INJECTION.read_text(encoding="utf-8"))
        malformed_end = kafka_offsets()
        result["steps"]["malformed_injection"] = {"result": injection, "stdout": injection_run["stdout"],
                                                   "end_offsets": malformed_end}
        malformed_catchup = wait_progress(malformed_end)
        result["steps"]["malformed_catchup"] = malformed_catchup
        if malformed_catchup["status"] != "passed":
            raise RuntimeError(malformed_catchup.get("error", "malformed replay catch-up failed"))

        verification_cmd = ["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1",
                            "scripts/verify_bronze.py", "--stage", "clean_rerun",
                            "--expected-rows", "100000", "--expected-distinct-event-ids", "100000",
                            "--expected-rejects", "4", "--injection-file", "/workspace/results/phase2_clean_malformed_injection.json",
                            "--result-file", "/workspace/results/phase3_cleanroom_bronze_verification.json",
                            "--standalone-result"]
        verify_run = run(verification_cmd, timeout=900, env=env)
        verification = json.loads((ROOT / "results/phase2_clean_rerun_verification.json").read_text(encoding="utf-8"))
        result["steps"]["verification_stdout"] = verify_run["stdout"]
        result["invariant_checks"] = verification["run"]["checks"]
        result["status"] = verification["status"]
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["blocked_at"] = "execution"
    result["run_finished_at_utc"] = utc_now()
    save(result)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
