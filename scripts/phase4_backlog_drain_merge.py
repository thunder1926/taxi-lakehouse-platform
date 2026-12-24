"""4.0b: Three-trial 1,000,000-row backlog drain benchmark on the
insert-only MERGE job. Same method as run_phase2_backlog_drain.py but
saves to results/phase4_backlog_drain_merge.json.

Comparison target: Phase 2b append-based median 4,950.163 rows/s.


Public export note: generated result/progress files are not bundled; see docs/PUBLISHING_NOTES.md."""

import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
import compose_env

ROOT = Path(__file__).resolve().parents[1]
RESULT_PATH = ROOT / "results/phase4_backlog_drain_merge.json"
TOPIC = "taxi.trips.raw"
KAFKA = compose_env.container_name("kafka")
STREAM = compose_env.container_name("bronze-stream")
EXPECTED_ROWS = 1_000_000
MIN_FULL_BATCH = 49_998   # saturated batch threshold (same as Phase 2b)


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def call(command, *, env=None, timeout=900, check=True):
    proc = subprocess.run(command, cwd=ROOT, env=env, capture_output=True,
                          text=True, timeout=timeout)
    item = {"command": command, "exit_code": proc.returncode,
            "stdout": proc.stdout, "stderr": proc.stderr}
    if check and proc.returncode:
        raise RuntimeError(json.dumps(item, ensure_ascii=False))
    return item


def kafka_offsets():
    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        enable_auto_commit=False,
        request_timeout_ms=10000,
        api_version_auto_timeout_ms=10000,
    )
    partitions = [TopicPartition(TOPIC, p)
                  for p in sorted(consumer.partitions_for_topic(TOPIC) or [])]
    values = {str(tp.partition): int(offset)
              for tp, offset in consumer.end_offsets(partitions).items()}
    consumer.close()
    return values


def producer_result(stdout):
    decoder = json.JSONDecoder()
    for i, char in enumerate(stdout):
        if char != "{":
            continue
        try:
            value, _ = decoder.raw_decode(stdout[i:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "rows_sent" in value:
            return value
    raise RuntimeError(f"producer emitted no result JSON; stdout tail={stdout[-2000:]!r}")


def parse_cpu(value):
    return float(value.strip().rstrip("%"))


class CpuSampler:
    def __init__(self):
        self.stop_event = threading.Event()
        self.samples = []
        self.errors = []
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        while not self.stop_event.is_set():
            try:
                proc = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                    cwd=ROOT, capture_output=True, text=True, timeout=15)
                if proc.returncode:
                    raise RuntimeError(proc.stderr.strip() or
                                       f"docker stats exited {proc.returncode}")
                containers = {}
                for line in proc.stdout.splitlines():
                    if not line.strip():
                        continue
                    item = json.loads(line)
                    name = item.get("Name", "")
                    if name.startswith(f"{compose_env.compose_project_name()}-"):
                        containers[name] = {
                            "cpu_percent": parse_cpu(item["CPUPerc"]),
                            "memory_usage": item["MemUsage"],
                        }
                if containers:
                    self.samples.append({"sampled_at_utc": utc_now(),
                                         "containers": containers})
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
            self.stop_event.wait(1)

    def start(self):
        self.thread.start()

    def finish(self):
        self.stop_event.set()
        self.thread.join(timeout=20)
        if not self.samples:
            raise RuntimeError("CPU sampler collected zero container samples")
        summary = {}
        for sample in self.samples:
            for name, values in sample["containers"].items():
                entry = summary.setdefault(name, {"cpu_percent_samples": [],
                                                   "memory_samples": []})
                entry["cpu_percent_samples"].append(values["cpu_percent"])
                entry["memory_samples"].append(values["memory_usage"])
        for name, entry in summary.items():
            cpu = entry["cpu_percent_samples"]
            entry["peak_cpu_percent"] = max(cpu)
            entry["mean_cpu_percent"] = sum(cpu) / len(cpu)
            entry["sample_count"] = len(cpu)
        return summary


def docker_state():
    proc = call(["docker", "inspect", KAFKA], check=True)
    item = json.loads(proc["stdout"])[0]
    return {
        "oom_killed": item["State"].get("OOMKilled"),
        "restart_count": item.get("RestartCount"),
        "status": item["State"].get("Status"),
    }


def reset_topic(env):
    command = ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092"]
    listing = call(["docker", "exec", KAFKA, *command, "--list"], env=env)
    if TOPIC in listing["stdout"].splitlines():
        call(["docker", "exec", KAFKA, *command, "--delete", "--topic", TOPIC], env=env)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            listed = call(["docker", "exec", KAFKA, *command, "--list"],
                          env=env)["stdout"].splitlines()
            if TOPIC not in listed:
                break
            time.sleep(1)
        else:
            raise RuntimeError(f"Kafka topic {TOPIC} remained after delete")
    return call(["docker", "exec", KAFKA, *command, "--create", "--topic", TOPIC,
                 "--partitions", "3", "--replication-factor", "1"], env=env)


def ensure_checkpoint_fresh(env):
    call(["docker", "compose", "--profile", "ingest", "rm", "-f",
          "bronze-stream", "checkpoint-init"], env=env)
    volumes = call(["docker", "volume", "ls", "--format", "{{.Name}}"],
                   env=env)["stdout"].splitlines()
    for name in volumes:
        if name.endswith("_bronze-checkpoints") or name == "bronze-checkpoints":
            call(["docker", "volume", "rm", name], env=env)
    call(["docker", "compose", "--profile", "ingest", "run", "--rm",
          "checkpoint-init"], env=env)


def progress_batches(path):
    if not path.exists():
        return []
    output = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            item = json.loads(line)
            source = item.get("sources", [{}])[0]
            start_offsets = source.get("startOffset") or {}
            end_offsets = source.get("endOffset") or {}
            start = start_offsets.get(TOPIC) or {}
            end = end_offsets.get(TOPIC) or {}
            if not start or not end:
                if not end:
                    continue
                start = {partition: 0 for partition in end}
            delta = sum(int(end[p]) - int(start.get(p, end[p])) for p in end)
            output.append({
                "timestamp": item["timestamp"],
                "batch_id": item.get("batchId"),
                "num_input_rows": item.get("numInputRows"),
                "kafka_offset_delta": delta,
                "trigger_execution_ms": item.get("durationMs", {}).get("triggerExecution"),
                "input_rows_per_second": item.get("inputRowsPerSecond"),
                "processed_rows_per_second": item.get("processedRowsPerSecond"),
            })
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            continue
    return output


def steady_window(batches):
    full = [row for row in batches if row["kafka_offset_delta"] >= MIN_FULL_BATCH]
    if len(full) < 3:
        raise RuntimeError(
            f"fewer than three full micro-batches (>={MIN_FULL_BATCH} offsets); "
            f"observed {len(full)}")
    selected = full[1:]
    start = datetime.fromisoformat(
        full[0]["timestamp"].replace("Z", "+00:00")).timestamp()
    end = datetime.fromisoformat(
        selected[-1]["timestamp"].replace("Z", "+00:00")).timestamp()
    elapsed = end - start
    rows = sum(item["kafka_offset_delta"] for item in selected)
    if elapsed <= 0 or rows <= 0:
        raise RuntimeError("steady-state window collected zero rows or elapsed time")
    return {
        "selection_rule": (
            f"saturated batches with >= {MIN_FULL_BATCH} Kafka offset delta; "
            "first full batch excluded; final partial trigger excluded"),
        "start_at_utc": full[0]["timestamp"],
        "end_at_utc": selected[-1]["timestamp"],
        "included_batch_ids": [item["batch_id"] for item in selected],
        "included_rows": rows,
        "elapsed_seconds": elapsed,
        "rows_per_second": rows / elapsed,
    }


def run_trial(index, env):
    run = {"run": index, "status": "running",
           "started_at_utc": utc_now(), "steps": {}}
    sampler = CpuSampler()
    try:
        call(["docker", "compose", "--profile", "ingest", "stop", "bronze-stream"],
             env=env)
        run["steps"]["tables_drop"] = call(
            ["powershell", "-NoProfile", "-File",
             "scripts/run_spark_job.ps1", "scripts/reset_bronze_tables.py"],
            env=env)
        ensure_checkpoint_fresh(env)
        run["steps"]["topic_create"] = reset_topic(env)
        progress_path = ROOT / f"results/phase4_backlog_merge_run_{index}_progress.jsonl"
        if progress_path.exists():
            progress_path.unlink()
        producer_start = kafka_offsets()
        publish = call(
            ["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
             "--file", "/data/yellow_tripdata_2024-01.parquet",
             "--rate", "20000",
             "--max-rows", str(EXPECTED_ROWS),
             "--start-row", "0", "--end-row", str(EXPECTED_ROWS),
             "--bootstrap-servers", "kafka:29092", "--topic", TOPIC],
            env=env, timeout=1800)
        producer = producer_result(publish["stdout"])
        produced_end = kafka_offsets()
        offset_count = sum(produced_end[p] - producer_start[p] for p in produced_end)
        run["producer"] = producer
        run["producer_start_offsets"] = producer_start
        run["produced_end_offsets"] = produced_end
        run["produced_offset_delta"] = offset_count
        if (producer.get("rows_sent") != EXPECTED_ROWS or
                offset_count != EXPECTED_ROWS):
            raise RuntimeError(
                f"offline publish mismatch: producer={producer.get('rows_sent')}, "
                f"Kafka offset delta={offset_count}, expected={EXPECTED_ROWS}")
        run["kafka_state_before_drain"] = docker_state()
        stream_env = env.copy()
        stream_env["QUERY_PROGRESS_FILE"] = \
            f"/workspace/results/{progress_path.name}"
        sampler.start()
        drain_started = utc_now()
        run["steps"]["stream_up"] = call(
            ["docker", "compose", "--profile", "ingest", "up", "-d",
             "bronze-stream"],
            env=stream_env)
        count_output = f"/workspace/results/phase4_backlog_merge_count_run_{index}.json"
        count_cmd = [
            "powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1",
            "scripts/wait_bronze_count.py",
            "--expected", str(EXPECTED_ROWS),
            "--timeout", "3600",
            "--output", count_output,
        ]
        call(count_cmd, env=stream_env, timeout=3900)
        run["cpu_summary_by_container"] = sampler.finish()
        run["cpu_samples"] = sampler.samples
        wait_result = json.loads(
            (ROOT / f"results/phase4_backlog_merge_count_run_{index}.json")
            .read_text(encoding="utf-8"))
        run["count_wait"] = wait_result
        run["drain_started_at_utc"] = drain_started
        run["drain_finished_at_utc"] = wait_result.get("finished_at_utc")
        run["drain_elapsed_seconds"] = wait_result.get("elapsed_seconds")
        run["drain_rate_rows_per_second"] = (
            EXPECTED_ROWS / run["drain_elapsed_seconds"]
            if run.get("drain_elapsed_seconds") else None)
        if wait_result.get("status") != "passed":
            raise RuntimeError(wait_result.get("error", "Bronze count wait failed"))
        batches = progress_batches(progress_path)
        run["query_progress"] = batches
        run["double_count_check"] = {
            "status": "passed" if all(
                x["num_input_rows"] == x["kafka_offset_delta"]
                for x in batches) else "failed",
            "mismatched_batches": [
                {"batch_id": x["batch_id"],
                 "num_input_rows": x["num_input_rows"],
                 "kafka_offset_delta": x["kafka_offset_delta"]}
                for x in batches
                if x["num_input_rows"] != x["kafka_offset_delta"]
            ],
        }
        run["steady_state"] = steady_window(batches)
        run["kafka_state_after_drain"] = docker_state()
        if sampler.errors:
            run["sampler_errors"] = sampler.errors
            raise RuntimeError(f"CPU sampler errors: {sampler.errors}")
        if run["double_count_check"]["status"] != "passed":
            raise RuntimeError(
                f"numInputRows differs from Kafka offset deltas: "
                f"{run['double_count_check']['mismatched_batches']}")
        before = run["kafka_state_before_drain"]
        after = run["kafka_state_after_drain"]
        run["kafka_oom_or_restart_during_run"] = {
            "oom_killed_before": before["oom_killed"],
            "oom_killed_after": after["oom_killed"],
            "restart_count_before": before["restart_count"],
            "restart_count_after": after["restart_count"],
            "oom_or_restart_observed": bool(
                after["oom_killed"] or
                after["restart_count"] != before["restart_count"]),
        }
        run["status"] = "passed"
    except Exception as exc:
        run["status"] = "failed"
        run["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if sampler.thread.is_alive():
            try:
                run["cpu_samples"] = sampler.samples
                run["cpu_summary_by_container"] = sampler.finish()
            except Exception as sample_exc:
                run["sampler_error"] = f"{type(sample_exc).__name__}: {sample_exc}"
                run["status"] = "failed"
        run["finished_at_utc"] = utc_now()
    return run


def main():
    result = {
        "status": "running",
        "started_at_utc": utc_now(),
        "environment": "Docker Desktop laptop; benchmark runs are not production capacity figures",
        "job_type": "insert-only MERGE by Kafka coordinate (Phase 3 onwards)",
        "append_based_phase2b_median_rows_per_second": 4950.163,
        "runs": [],
    }
    gate = subprocess.run(["docker", "version"], cwd=ROOT,
                          capture_output=True, text=True)
    if gate.returncode or "Server:" not in gate.stdout:
        result["status"] = "blocked"
        result["docker_version"] = {
            "exit_code": gate.returncode,
            "stdout": gate.stdout,
            "stderr": gate.stderr,
        }
        result["error"] = (gate.stdout + gate.stderr).strip()
        result["finished_at_utc"] = utc_now()
        RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
        return 2
    env = os.environ.copy()
    try:
        call(["docker", "compose", "up", "-d"], env=env)
        for index in range(1, 4):
            run = run_trial(index, env)
            result["runs"].append(run)
            RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n",
                                   encoding="utf-8")
        good = [x["steady_state"]["rows_per_second"]
                for x in result["runs"] if x.get("status") == "passed"]
        if len(good) == 3:
            ordered = sorted(good)
            result["median_steady_state_rows_per_second"] = ordered[1]
            result["median_drain_seconds"] = sorted(
                x["drain_elapsed_seconds"] for x in result["runs"])[1]
            diff = result["median_steady_state_rows_per_second"] - 4950.163
            result["comparison_to_append_based_rows_per_second"] = {
                "append_based_median": 4950.163,
                "merge_based_median": result["median_steady_state_rows_per_second"],
                "delta": diff,
                "delta_pct": diff / 4950.163 * 100,
            }
            result["status"] = "passed"
        else:
            result["status"] = "failed"
            result["error"] = "One or more backlog-drain trials failed; see per-run errors."
    except Exception as exc:
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    result["finished_at_utc"] = utc_now()
    RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
