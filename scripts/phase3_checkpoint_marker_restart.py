"""Restart the stream container, then prove a marker reached its checkpoint and Bronze."""
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
import compose_env

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = compose_env.container_name("bronze-stream")
KAFKA = compose_env.container_name("kafka")
TOPIC = "taxi.trips.raw"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def run(command, timeout=180):
    p = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, timeout=timeout)
    if p.returncode:
        raise RuntimeError(f"{command!r} exited {p.returncode}: {p.stdout[-1000:]} {p.stderr[-1000:]}")
    return p.stdout


def offsets():
    output = run(["docker", "exec", KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092", "--topic", TOPIC, "--time", "-1"])
    values = {p: int(o) for _, p, o in re.findall(r"taxi\.trips\.raw:(\d+):(\d+)", output)}
    if not values:
        raise RuntimeError("Kafka end-offset measurement collected zero partition samples")
    return values


def checkpoint():
    names = run(["docker", "exec", CONTAINER, "bash", "-lc", "find /checkpoints/bronze/commits -maxdepth 1 -type f -printf '%f\\n' | sort -n | tail -1"]).strip()
    if not names:
        return None
    batch = int(names)
    raw = run(["docker", "exec", CONTAINER, "cat", f"/checkpoints/bronze/offsets/{batch}"])
    records = [line for line in raw.splitlines() if line.strip()]
    if not records:
        raise RuntimeError(f"Checkpoint batch {batch} has zero offset records")
    doc = json.loads(records[-1])
    values = doc.get(TOPIC)
    if not values:
        raise RuntimeError(f"Checkpoint batch {batch} has zero topic partition offsets")
    return batch, {str(k): int(v) for k, v in values.items()}


def main():
    n = int(sys.argv[1])
    if n not in (1, 2):
        raise SystemExit("run number must be 1 or 2")
    dest = ROOT / f"results/phase3_checkpoint_marker_restart_{n}.json"
    if dest.exists():
        raise SystemExit(f"refusing to overwrite {dest}")
    r = {"status": "running", "run_number": n, "started_at_utc": now(), "shared_progress_file_used": False, "checkpoint_samples": []}
    try:
        # Start an already-created container and preserve its named checkpoint volume.
        r["restart_up_requested_at_utc"] = now()
        run(["docker", "stop", "--time", "20", CONTAINER])
        run(["docker", "start", CONTAINER])
        ready_deadline = time.monotonic() + 300
        ready = False
        while time.monotonic() < ready_deadline:
            logs = run(["docker", "logs", "--since", r["restart_up_requested_at_utc"], CONTAINER])
            if "Successfully started service 'sparkDriver'" in logs:
                ready = True
                break
            time.sleep(2)
        if not ready:
            raise RuntimeError("Spark driver startup log was not observed within 300 seconds")
        r["restart_driver_ready_at_utc"] = now()
        r["restart_startup_seconds"] = round((datetime.fromisoformat(r["restart_driver_ready_at_utc"].replace("Z", "+00:00")) - datetime.fromisoformat(r["restart_up_requested_at_utc"].replace("Z", "+00:00"))).total_seconds(), 3)
        before = offsets()
        r["kafka_end_offsets_before_marker"] = before
        r["marker_publish_started_at_utc"] = now()
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT / "src")
        producer = subprocess.run([sys.executable, "-m", "producer", "--file", "data/raw/yellow_tripdata_2024-01.parquet", "--rate", "5000", "--max-rows", "1", "--start-row", "100001", "--end-row", "100002", "--bootstrap-servers", "localhost:9092", "--topic", TOPIC], cwd=ROOT, env=env, text=True, capture_output=True, timeout=180)
        r["producer_exit_code"] = producer.returncode
        if producer.returncode:
            raise RuntimeError(f"marker producer exited {producer.returncode}: {producer.stdout[-1000:]} {producer.stderr[-1000:]}")
        r["producer_output"] = producer.stdout
        after = offsets()
        r["kafka_end_offsets_after_marker"] = after
        changed = [p for p in after if after[p] == before[p] + 1]
        if len(changed) != 1 or any(after[p] < before[p] or after[p] > before[p] + 1 for p in after):
            raise RuntimeError(f"expected exactly one marker offset increment; before={before}, after={after}")
        part = changed[0]
        coordinate = {"topic": TOPIC, "partition": int(part), "offset": before[part]}
        r["marker_kafka_coordinate"] = coordinate
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            cp = checkpoint()
            if cp:
                batch, values = cp
                r["checkpoint_samples"].append({"sampled_at_utc": now(), "committed_batch": batch, "committed_offsets": values})
                if all(values.get(p, -1) >= after[p] for p in after):
                    r["latest_committed_batch"] = batch
                    r["checkpoint_reached_at_utc"] = now()
                    r["seconds_from_marker_publish_to_checkpoint"] = round((datetime.fromisoformat(r["checkpoint_reached_at_utc"].replace("Z", "+00:00")) - datetime.fromisoformat(r["marker_publish_started_at_utc"].replace("Z", "+00:00"))).total_seconds(), 3)
                    break
            time.sleep(3)
        else:
            raise RuntimeError("timed out waiting for committed checkpoint offsets to reach Kafka end offsets")
        coordinate_path = f"results/phase3_checkpoint_marker_coordinate_{n}.json"
        verifier = subprocess.run(["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1", "scripts/phase3_check_checkpoint_marker.py", "--partition", str(coordinate["partition"]), "--offset", str(coordinate["offset"]), "--output", f"/workspace/{coordinate_path}"], cwd=ROOT, text=True, capture_output=True, timeout=300)
        r["coordinate_check_exit_code"] = verifier.returncode
        r["coordinate_check_result_file"] = coordinate_path
        if verifier.returncode:
            raise RuntimeError(f"coordinate verifier exited {verifier.returncode}: {verifier.stdout[-1000:]} {verifier.stderr[-1000:]}")
        check = json.loads((ROOT / coordinate_path).read_text(encoding="utf-8"))
        r["coordinate_check"] = check
        if check.get("status") != "passed" or check.get("bronze_rows_at_coordinate") != 1:
            raise RuntimeError(f"marker coordinate invariant failed: {check}")
        r["status"] = "passed"
    except Exception as e:
        r["status"] = "failed"
        r["error"] = f"{type(e).__name__}: {e}"
    finally:
        r["finished_at_utc"] = now()
        dest.write_text(json.dumps(r, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(r, indent=2))
    return 0 if r["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
