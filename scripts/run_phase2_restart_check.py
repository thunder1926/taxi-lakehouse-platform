"""Exercise graceful stop and SIGKILL recovery during real 100k-row replays.

Public export note: generated result/progress files are not bundled; see docs/PUBLISHING_NOTES.md."""


import json
import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
import compose_env

RESULT_PATH = Path("results/phase3_restart_check.json")
CONTAINER = compose_env.container_name("bronze-stream")
TOPIC = "taxi.trips.raw"


def offsets():
    consumer = KafkaConsumer(bootstrap_servers="localhost:9092", enable_auto_commit=False,
                             request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
    partitions = [TopicPartition(TOPIC, p) for p in sorted(consumer.partitions_for_topic(TOPIC) or [])]
    value = {str(tp.partition): end for tp, end in consumer.end_offsets(partitions).items()}
    consumer.close()
    return value


def producer_command():
    return ["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
            "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", "5000",
            "--max-rows", "100000", "--start-row", "0", "--end-row", "100000",
            "--bootstrap-servers", "kafka:29092", "--topic", TOPIC]


def checkpoint_offsets():
    latest = subprocess.run(["docker", "exec", CONTAINER, "bash", "-lc",
        "find /checkpoints/bronze/commits -maxdepth 1 -type f -printf '%f\\n' | sort -n | tail -1"],
        capture_output=True, text=True)
    if latest.returncode:
        raise RuntimeError(f"checkpoint commit discovery failed: {latest.stderr.strip()}")
    batch = latest.stdout.strip()
    if not batch:
        return None
    parsed = subprocess.run(["docker", "exec", CONTAINER, "cat", f"/checkpoints/bronze/offsets/{batch}"],
                            capture_output=True, text=True)
    if parsed.returncode:
        raise RuntimeError(f"checkpoint offset read failed for batch {batch}: {parsed.stderr.strip()}")
    records = [line for line in parsed.stdout.splitlines() if line.strip()]
    if not records:
        raise RuntimeError(f"checkpoint offset file for batch {batch} has zero records")
    offsets_by_topic = json.loads(records[-1]).get(TOPIC)
    if not offsets_by_topic:
        raise RuntimeError(f"checkpoint batch {batch} has zero Kafka partition offsets")
    return int(batch), {str(p): int(offset) for p, offset in offsets_by_topic.items()}


def wait_for_offsets(expected_offsets, timeout=240):
    deadline = time.monotonic() + timeout
    observations = []
    while time.monotonic() < deadline:
        current = offsets()
        checkpoint = checkpoint_offsets()
        if checkpoint is None:
            observations.append({"at_unix": time.time(), "end_offsets": current, "checkpoint": None})
            time.sleep(5)
            continue
        batch, processed = checkpoint
        lag = {p: int(current[p]) - int(processed.get(p, -1)) for p in current}
        observations.append({"at_unix": time.time(), "end_offsets": current, "checkpoint_batch": batch, "committed_offsets": processed, "lag_by_partition": lag})
        if all(int(processed.get(p, -1)) >= int(value) for p, value in expected_offsets.items()):
            return {"status": "passed", "observations": observations}
        time.sleep(5)
    return {"status": "failed", "error": "timed out waiting for Spark progress to reach Kafka end offsets", "observations": observations}


def extract_producer(text):
    decoder = json.JSONDecoder()
    for index, character in enumerate(text):
        if character == "{":
            try:
                value, _ = decoder.raw_decode(text[index:])
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict) and "rows_sent" in value:
                return value
    raise RuntimeError(f"producer result JSON missing; output tail={text[-2000:]!r}")


def latest_progress():
    configured = os.environ.get("QUERY_PROGRESS_FILE", "/workspace/results/phase3_cleanroom_progress.jsonl")
    if configured.startswith("/workspace/"):
        configured = configured.removeprefix("/workspace/")
    path = Path(configured)
    if not path.exists():
        return None
    latest = None
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            latest = json.loads(line)
        except json.JSONDecodeError:
            pass
    if latest:
        return latest.get("sources", [{}])[0].get("endOffset", {}).get(TOPIC)
    return None


def wait_until_caught_up(timeout=240):
    deadline = time.monotonic() + timeout
    observations = []
    while time.monotonic() < deadline:
        current = offsets()
        checkpoint = checkpoint_offsets()
        if checkpoint is None:
            observations.append({"at_unix": time.time(), "end_offsets": current, "checkpoint": None})
            time.sleep(5)
            continue
        batch, processed = checkpoint
        lag = {p: int(current[p]) - int(processed.get(p, -1)) for p in current}
        observations.append({"at_unix": time.time(), "end_offsets": current, "checkpoint_batch": batch, "committed_offsets": processed, "lag_by_partition": lag})
        if all(int(processed.get(p, -1)) >= int(current[p]) for p in current):
            return {"status": "passed", "observations": observations}
        time.sleep(5)
    if not observations:
        raise RuntimeError("checkpoint catch-up measurement collected zero samples")
    return {"status": "failed", "error": "timed out waiting for committed checkpoint offsets to reach Kafka end offsets", "observations": observations}


def run_restart(kind, expected_total, stage_name, expected_rejects, injection_file):
    initial_offsets = offsets()
    command = producer_command()
    producer_process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    start_deadline = time.monotonic() + 60
    observed_increase = False
    while time.monotonic() < start_deadline:
        time.sleep(2)
        current = offsets()
        if any(current[p] > initial_offsets[p] for p in current):
            observed_increase = True
            break
        if producer_process.poll() is not None:
            break
    attempt = {"kind": kind, "producer_command": command, "initial_offsets": initial_offsets,
               "offset_increase_before_stop": observed_increase}
    if not observed_increase:
        producer_out, producer_err = producer_process.communicate(timeout=30)
        raise RuntimeError(f"Kafka offsets did not increase during {kind} producer; stdout={producer_out[-1000:]!r} stderr={producer_err[-1000:]!r}")
    if kind == "graceful":
        stopped = subprocess.run(["docker", "stop", "--time", "20", CONTAINER], capture_output=True, text=True)
        attempt["stop_command"] = "docker stop --time 20 " + CONTAINER
    else:
        stopped = subprocess.run(["docker", "kill", CONTAINER], capture_output=True, text=True)
        attempt["stop_command"] = "docker kill " + CONTAINER
    attempt["stop_exit_code"] = stopped.returncode
    attempt["stop_stdout"] = stopped.stdout.strip()
    attempt["stop_stderr"] = stopped.stderr.strip()
    if stopped.returncode:
        producer_process.terminate()
        raise RuntimeError(f"{attempt['stop_command']} exited {stopped.returncode}: {stopped.stderr.strip()}")
    if kind == "graceful":
        started = subprocess.run(["docker", "start", CONTAINER], capture_output=True, text=True)
        attempt["restart_command"] = "docker start " + CONTAINER
        attempt["restart_exit_code"] = started.returncode
        attempt["restart_stdout"] = started.stdout.strip()
        attempt["restart_stderr"] = started.stderr.strip()
        if started.returncode:
            producer_process.terminate()
            raise RuntimeError(f"docker start failed after graceful stop: {started.stderr.strip()}")
    else:
        deadline = time.monotonic() + 60
        state = ""
        while time.monotonic() < deadline:
            state_proc = subprocess.run(["docker", "inspect", CONTAINER, "--format", "{{.State.Status}}"], capture_output=True, text=True)
            state = state_proc.stdout.strip()
            if state == "running":
                break
            time.sleep(2)
        attempt["restart_policy_state"] = state
        if state != "running":
            started = subprocess.run(["docker", "start", CONTAINER], capture_output=True, text=True)
            attempt["restart_command"] = "docker start " + CONTAINER
            attempt["restart_exit_code"] = started.returncode
            attempt["restart_stderr"] = started.stderr.strip()
            if started.returncode:
                producer_process.terminate()
                raise RuntimeError(f"container failed to restart after kill: {started.stderr.strip()}")
    producer_out, producer_err = producer_process.communicate()
    attempt["producer_stderr"] = producer_err[-2000:]
    if producer_process.returncode:
        raise RuntimeError(f"producer returned {producer_process.returncode}: {producer_err[-2000:]}")
    attempt["producer"] = extract_producer(producer_out)
    target_offsets = offsets()
    attempt["caught_up"] = wait_until_caught_up()
    if attempt["caught_up"]["status"] != "passed":
        raise RuntimeError(attempt["caught_up"]["error"])
    verification = subprocess.run(["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1",
        "scripts/verify_bronze.py", "--stage", stage_name, "--expected-rows", str(expected_total),
        "--expected-distinct-event-ids", str(100000 + (1 if stage_name == "checkpoint_compose_restart" else 0)),
        "--expected-rejects", str(expected_rejects), "--injection-file", injection_file,
        "--source-start-row", "0", "--source-rows", "100000"], capture_output=True, text=True)
    attempt["verification_exit_code"] = verification.returncode
    if verification.returncode:
        raise RuntimeError(f"restart invariant verifier failed for {kind}; stdout={verification.stdout[-3000:]!r} stderr={verification.stderr[-3000:]!r}")
    all_results = json.loads(Path("results/phase2_bronze_verification.json").read_text(encoding="utf-8"))
    attempt["invariant_result"] = all_results["stages"][stage_name]
    return attempt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-rows", type=int, default=200000)
    parser.add_argument("--expected-rejects", type=int, default=0)
    parser.add_argument("--injection-file", default="results/phase2_malformed_injection.json")
    args = parser.parse_args()
    result = {"status": "running", "checkpoint_location": f"named Docker volume {compose_env.volume_name('bronze-checkpoints')}:/checkpoints",
              "base_rows": args.base_rows, "expected_rejects": args.expected_rejects,
              "replay_rows_each": 100000, "checks": []}
    try:
        graceful = run_restart("graceful", args.base_rows + 100000, "restart_graceful",
                               args.expected_rejects, args.injection_file)
        result["checks"].append(graceful)
        result["status"] = "partial"
        RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        killed = run_restart("kill", args.base_rows + 200000, "restart_kill",
                             args.expected_rejects, args.injection_file)
        result["checks"].append(killed)
        down = subprocess.run(["docker", "compose", "down"], capture_output=True, text=True)
        compose_check = {"kind": "compose_down_up_named_volume", "down_exit_code": down.returncode,
                         "down_stdout": down.stdout.strip(), "down_stderr": down.stderr.strip()}
        if down.returncode:
            raise RuntimeError(f"docker compose down failed: {down.stderr.strip()}")
        volume = subprocess.run(["docker", "volume", "inspect", compose_env.volume_name("bronze-checkpoints"), "--format", "{{.Name}}"], capture_output=True, text=True)
        compose_check["checkpoint_volume_after_down"] = volume.stdout.strip()
        if volume.returncode:
            raise RuntimeError(f"checkpoint volume missing after docker compose down: {volume.stderr.strip()}")
        up = subprocess.run(["docker", "compose", "up", "-d"], capture_output=True, text=True)
        compose_check["base_up_exit_code"] = up.returncode
        compose_check["base_up_stdout"] = up.stdout.strip()
        compose_check["base_up_stderr"] = up.stderr.strip()
        if up.returncode:
            raise RuntimeError(f"docker compose up failed: {up.stderr.strip()}")
        ingest_up = subprocess.run(["docker", "compose", "--profile", "ingest", "up", "-d", "bronze-stream"], capture_output=True, text=True)
        compose_check["ingest_up_exit_code"] = ingest_up.returncode
        compose_check["ingest_up_stdout"] = ingest_up.stdout.strip()
        compose_check["ingest_up_stderr"] = ingest_up.stderr.strip()
        if ingest_up.returncode:
            raise RuntimeError(f"ingest service did not recreate after down/up: {ingest_up.stderr.strip()}")
        command = ["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
                   "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", "5000",
                   "--max-rows", "1", "--start-row", "100000", "--end-row", "100001",
                   "--bootstrap-servers", "kafka:29092", "--topic", TOPIC]
        marker = subprocess.run(command, capture_output=True, text=True)
        compose_check["checkpoint_marker_producer_exit_code"] = marker.returncode
        if marker.returncode:
            raise RuntimeError(f"checkpoint marker publish failed: {marker.stderr[-2000:]}")
        compose_check["checkpoint_marker_producer"] = extract_producer(marker.stdout)
        compose_check["caught_up"] = wait_until_caught_up()
        if compose_check["caught_up"]["status"] != "passed":
            raise RuntimeError(compose_check["caught_up"]["error"])
        verification = subprocess.run(["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1",
            "scripts/verify_bronze.py", "--stage", "checkpoint_compose_restart", "--expected-rows", str(args.base_rows + 200001),
            "--expected-distinct-event-ids", "100001", "--expected-rejects", str(args.expected_rejects),
            "--injection-file", args.injection_file,
            "--source-start-row", "0", "--source-rows", "100000"], capture_output=True, text=True)
        compose_check["verification_exit_code"] = verification.returncode
        if verification.returncode:
            raise RuntimeError(f"compose down/up checkpoint invariant failed: {verification.stdout[-2000:]} {verification.stderr[-2000:]}")
        all_results = json.loads(Path("results/phase2_bronze_verification.json").read_text(encoding="utf-8"))
        compose_check["invariant_result"] = all_results["stages"]["checkpoint_compose_restart"]
        result["checks"].append(compose_check)
        result["status"] = "passed"
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
