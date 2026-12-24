"""Run three 100k producer rates plus a 1M run while sampling stack memory and lag."""

import json
import re
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

RESULT = Path("results/phase2_throughput.json")
PROGRESS = Path("results/phase2_query_progress.jsonl")
BOOTSTRAP = "localhost:9092"
TOPIC = "taxi.trips.raw"


def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_mem(value):
    match = re.match(r"\s*([0-9.]+)\s*([A-Za-z]+)", value)
    if not match:
        raise ValueError(f"unrecognized Docker stats memory value: {value!r}")
    number, unit = match.groups()
    scale = {"B": 1, "kB": 1000, "KB": 1000, "KiB": 1024, "MB": 1_000_000,
             "MiB": 1024**2, "GB": 1_000_000_000, "GiB": 1024**3}[unit]
    return int(float(number) * scale)


def docker_stats():
    proc = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"], capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError(proc.stderr.strip() or f"docker stats exited {proc.returncode}")
    values = {}
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        name = item.get("Name", "")
        if name.startswith(f"{__import__('compose_env').compose_project_name()}-"):
            cpu_text = item.get("CPUPerc", "0%").rstrip("%")
            values[name] = {"current_bytes": parse_mem(item["MemUsage"].split(" /")[0]),
                            "mem_usage": item["MemUsage"], "cpu_percent": float(cpu_text or 0)}
    return values


class Sampler:
    def __init__(self):
        self.samples = []
        self.errors = []
        self.stop = threading.Event()
        self.latest_progress = None
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        while not self.stop.is_set():
            try:
                sample = {"sampled_at_utc": now_utc(), "containers": docker_stats()}
                consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False,
                                         request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
                partitions = [TopicPartition(TOPIC, p) for p in (consumer.partitions_for_topic(TOPIC) or [])]
                ends = consumer.end_offsets(partitions) if partitions else {}
                consumer.close()
                progress = read_latest_progress()
                lag = None
                if progress:
                    processed = progress.get("sources", [{}])[0].get("endOffset", {}).get(TOPIC, {})
                    lag = sum(max(0, int(ends[tp]) - int(processed.get(str(tp.partition), ends[tp]))) for tp in partitions)
                sample["consumer_lag_messages"] = lag
                self.samples.append(sample)
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
            self.stop.wait(1)

    def start(self):
        self.thread.start()

    def finish(self):
        self.stop.set()
        self.thread.join(timeout=10)
        if not self.samples:
            raise RuntimeError("Docker memory/lag sampler collected zero samples")
        peaks = {}
        cpu_values = {}
        for sample in self.samples:
            for name, current in sample["containers"].items():
                if name not in peaks or current["current_bytes"] > peaks[name]["peak_bytes"]:
                    peaks[name] = {"peak_bytes": current["current_bytes"], "peak_sample": current["mem_usage"]}
                cpu_values.setdefault(name, []).append(current["cpu_percent"])
        for name, values in cpu_values.items():
            peaks[name]["peak_cpu_percent"] = max(values)
            peaks[name]["mean_cpu_percent"] = sum(values) / len(values)
        return peaks


def read_latest_progress():
    if not PROGRESS.exists():
        return None
    latest = None
    with PROGRESS.open(encoding="utf-8") as source:
        for line in source:
            try:
                latest = json.loads(line)
            except json.JSONDecodeError:
                continue
    return latest


def progress_between(start_utc, end_utc):
    if not PROGRESS.exists():
        return []
    start = datetime.fromisoformat(start_utc.replace("Z", "+00:00"))
    end = datetime.fromisoformat(end_utc.replace("Z", "+00:00"))
    out = []
    for line in PROGRESS.read_text(encoding="utf-8").splitlines():
        try:
            p = json.loads(line)
            at = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00"))
            if start <= at <= end:
                out.append({"timestamp": p["timestamp"], "batch_id": p["batchId"],
                            "num_input_rows": p["numInputRows"],
                            "input_rows_per_second": p["inputRowsPerSecond"],
                            "processed_rows_per_second": p["processedRowsPerSecond"],
                            "trigger_execution_ms": p["durationMs"].get("triggerExecution"),
                            "source_offsets": p.get("sources", [{}])[0].get("endOffset", {}).get(TOPIC, {})})
        except (ValueError, KeyError, TypeError, json.JSONDecodeError):
            continue
    return out


def kafka_end_offsets():
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False,
                             request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
    partitions = [TopicPartition(TOPIC, p) for p in (consumer.partitions_for_topic(TOPIC) or [])]
    values = {str(tp.partition): int(offset) for tp, offset in consumer.end_offsets(partitions).items()}
    consumer.close()
    return values


def offset_delta(start_offsets, end_offsets):
    return sum(int(end_offsets[p]) - int(start_offsets[p]) for p in end_offsets)


def wait_until_caught_up(timeout=300):
    deadline = time.monotonic() + timeout
    observations = []
    while time.monotonic() < deadline:
        latest = read_latest_progress()
        processed = latest.get("sources", [{}])[0].get("endOffset", {}).get(TOPIC, {}) if latest else {}
        ends = kafka_end_offsets()
        lag = {partition: max(0, ends[partition] - int(processed.get(partition, ends[partition]))) for partition in ends}
        observations.append({"at_utc": now_utc(), "lag_by_partition": lag})
        if all(value == 0 for value in lag.values()):
            return {"status": "passed", "observations": observations}
        time.sleep(2)
    return {"status": "failed", "error": "Spark did not reach Kafka end offsets within 300 seconds", "observations": observations}


def measure_latency(start_utc, end_utc):
    cmd = ["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1", "scripts/measure_bronze_latency.py",
           "--start-utc", start_utc, "--end-utc", end_utc, "--output", "/workspace/results/phase2_latency.json"]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError(f"latency query failed: stdout={proc.stdout[-2000:]!r} stderr={proc.stderr[-2000:]!r}")
    return json.loads(Path("results/phase2_latency.json").read_text(encoding="utf-8"))


def compose_producer(rate, rows):
    cmd = ["docker", "compose", "--profile", "tools", "run", "--rm", "producer",
           "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", str(rate),
           "--max-rows", str(rows), "--start-row", "0", "--end-row", str(rows),
           "--bootstrap-servers", "kafka:29092", "--topic", TOPIC]
    return subprocess.run(cmd, capture_output=True, text=True)


def producer_result(stdout):
    decoder = json.JSONDecoder()
    for index, character in enumerate(stdout):
        if character != "{":
            continue
        try:
            value, _ = decoder.raw_decode(stdout[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "rows_sent" in value:
            return value
    raise ValueError(f"producer emitted no parseable result JSON; stdout tail={stdout[-2000:]!r}")


def main():
    Path("results").mkdir(exist_ok=True)
    if PROGRESS.exists():
        PROGRESS.unlink()
    machine = json.loads(Path("results/phase2_machine_spec.json").read_text(encoding="utf-8"))
    sampler = Sampler()
    result = {"status": "running", "machine": {"description": "This laptop under Docker Desktop; not production numbers.",
              "logical_cpu_cores": machine["host_logical_cpu_cores"],
              "installed_ram_bytes": machine["host_installed_ram_bytes"],
              "docker_engine_memory_bytes": machine["docker_engine_memory_bytes"],
              "container_memory_limits_bytes": machine["docker_compose_service_memory_limits"],
              "source_file": "results/phase2_machine_spec.json (also summarized in docs/env.md)"},
              "runs": [], "sampling_errors": sampler.errors}
    sampler.start()
    try:
        for kind, rate, rows in [("100k", 1000, 100000), ("100k", 5000, 100000), ("100k", 10000, 100000)]:
            start_utc = now_utc()
            start_offsets = kafka_end_offsets()
            proc = compose_producer(rate, rows)
            producer_end_utc = now_utc()
            if proc.returncode:
                raise RuntimeError(f"producer failed at requested rate {rate}: {proc.stderr.strip() or proc.stdout.strip()}")
            producer = producer_result(proc.stdout)
            caught_up = wait_until_caught_up()
            if caught_up["status"] != "passed":
                raise RuntimeError(caught_up["error"])
            end_utc = now_utc()
            final_offsets = kafka_end_offsets()
            run = {"kind": kind, "requested_rate_rows_per_second": rate, "producer": producer,
                   "start_utc": start_utc, "producer_end_utc": producer_end_utc, "end_utc": end_utc,
                   "start_kafka_end_offsets": start_offsets, "final_kafka_end_offsets": final_offsets,
                   "catch_up": caught_up, "query_progress": progress_between(start_utc, end_utc)}
            run["streaming_rows_processed"] = offset_delta(start_offsets, final_offsets)
            elapsed = (datetime.fromisoformat(end_utc.replace("Z", "+00:00")) - datetime.fromisoformat(start_utc.replace("Z", "+00:00"))).total_seconds()
            run["end_to_end_ingest_rate_rows_per_second"] = run["streaming_rows_processed"] / elapsed if elapsed else None
            result["runs"].append(run)
            RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        achieved = [r["end_to_end_ingest_rate_rows_per_second"] for r in result["runs"]]
        best = max(result["runs"], key=lambda r: r["end_to_end_ingest_rate_rows_per_second"])
        rate = best["requested_rate_rows_per_second"]
        start_utc = now_utc()
        start_offsets = kafka_end_offsets()
        proc = compose_producer(rate, 1000000)
        producer_end_utc = now_utc()
        if proc.returncode:
            raise RuntimeError(f"1,000,000-row producer failed: {proc.stderr.strip() or proc.stdout.strip()}")
        producer = producer_result(proc.stdout)
        caught_up = wait_until_caught_up()
        if caught_up["status"] != "passed":
            raise RuntimeError(caught_up["error"])
        end_utc = now_utc()
        final_offsets = kafka_end_offsets()
        large = {"rows": 1000000, "requested_rate_rows_per_second": rate,
                 "producer": producer, "start_utc": start_utc, "producer_end_utc": producer_end_utc,
                 "end_utc": end_utc, "start_kafka_end_offsets": start_offsets,
                 "final_kafka_end_offsets": final_offsets, "catch_up": caught_up,
                 "query_progress": progress_between(start_utc, end_utc)}
        large["streaming_rows_processed"] = offset_delta(start_offsets, final_offsets)
        large_elapsed = (datetime.fromisoformat(end_utc.replace("Z", "+00:00")) - datetime.fromisoformat(start_utc.replace("Z", "+00:00"))).total_seconds()
        large["end_to_end_ingest_rate_rows_per_second"] = large["streaming_rows_processed"] / large_elapsed if large_elapsed else None
        result["large_run"] = large
        result["peak_container_memory"] = sampler.finish()
        result["sampler_sample_count"] = len(sampler.samples)
        result["consumer_lag_samples"] = [{"sampled_at_utc": x["sampled_at_utc"], "messages": x["consumer_lag_messages"]} for x in sampler.samples]
        result["component_saturation_evidence"] = {"producer_rates_rows_per_second": achieved,
            "spark_max_processed_rows_per_second": max((p["processed_rows_per_second"] for r in result["runs"] + [result["large_run"]] for p in r["query_progress"]), default=None),
            "lag_max_messages": max((x["messages"] for x in result["consumer_lag_samples"] if x["messages"] is not None), default=None),
            "peak_cpu_percent_by_container": {name: values["peak_cpu_percent"] for name, values in result["peak_container_memory"].items()}}
        result["large_run"]["end_to_end_latency"] = measure_latency(start_utc, producer_end_utc)
        result["status"] = "passed"
    except Exception as exc:
        if sampler.thread.is_alive():
            try:
                peaks = sampler.finish()
                result["peak_container_memory"] = peaks
                result["sampler_sample_count"] = len(sampler.samples)
            except Exception as sample_exc:
                result["sampling_error"] = f"{type(sample_exc).__name__}: {sample_exc}"
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
