"""Run the two-pass 10,000-row Kafka replay check and sample Docker memory."""

import json
import random
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from producer.events import event_id
from producer.replay import iter_events, replay


SOURCE = Path("data/raw/yellow_tripdata_2024-01.parquet")
TOPIC = "taxi.trips.raw"
BOOTSTRAP = "localhost:9092"
ROW_COUNT = 10_000


def mem_bytes(value: str) -> int:
    match = re.match(r"\s*([0-9.]+)\s*([A-Za-z]+)", value)
    if not match:
        raise ValueError(f"unrecognized Docker stats memory value: {value!r}")
    number, unit = match.groups()
    scale = {"B": 1, "kB": 1000, "KB": 1000, "KiB": 1024, "MB": 1_000_000,
             "MiB": 1024**2, "GB": 1_000_000_000, "GiB": 1024**3}[unit]
    return int(float(number) * scale)


def stats_sample():
    p = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                       capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(p.stderr.strip() or f"docker stats exited {p.returncode}")
    found = {}
    for line in p.stdout.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        name = item.get("Name", "")
        if __import__("compose_env").compose_project_name() in name:
            found[name] = {"current_bytes": mem_bytes(item["MemUsage"].split(" /")[0]),
                           "mem_usage": item["MemUsage"]}
    return found


def kafka_segment(before, expected_count):
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False,
                             consumer_timeout_ms=1000, request_timeout_ms=5000)
    partitions = list(before.keys())
    after = consumer.end_offsets(partitions)
    targets = after
    consumer.assign(partitions)
    for tp in partitions:
        consumer.seek(tp, before[tp])
    records = []
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline and any(consumer.position(tp) < targets[tp] for tp in partitions):
        batches = consumer.poll(timeout_ms=1000)
        for messages in batches.values():
            records.extend(json.loads(message.value) for message in messages)
    positions = {str(tp.partition): consumer.position(tp) for tp in partitions}
    consumer.close()
    if len(records) != expected_count:
        raise RuntimeError(f"captured {len(records)} Kafka messages; expected {expected_count}; positions={positions} targets={{{', '.join(f'{tp.partition}: {targets[tp]}' for tp in partitions)}}}")
    return records, after


def replay_twice():
    expected = {event_id(SOURCE, index): event for index, event in iter_events(
        SOURCE, start_row=0, end_row=ROW_COUNT
    )}
    if len(expected) != ROW_COUNT:
        raise RuntimeError(f"source produced {len(expected)} rows; expected {ROW_COUNT}")
    probe = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False,
                          request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
    partitions = probe.partitions_for_topic(TOPIC)
    if not partitions:
        raise RuntimeError(f"Kafka topic {TOPIC!r} is missing or has no partitions")
    tps = [TopicPartition(TOPIC, partition) for partition in sorted(partitions)]
    probe.assign(tps)
    offsets = probe.end_offsets(tps)
    probe.close()

    runs = []
    event_sets = []
    start_offsets = offsets
    for _ in range(2):
        result = replay(file=str(SOURCE), rate=100.0, bootstrap_servers=BOOTSTRAP,
                        topic=TOPIC, max_rows=ROW_COUNT, start_row=0, end_row=ROW_COUNT)
        runs.append(result)
        if result["status"] != "sent":
            raise RuntimeError(f"producer replay failed: {result}")
        records, offsets = kafka_segment(start_offsets, ROW_COUNT)
        start_offsets = offsets
        event_sets.append(records)
    ids = [[record["event_id"] for record in batch] for batch in event_sets]
    random.seed(20261022)
    sample_ids = random.sample(sorted(expected), 100)
    checks = []
    for pass_no, batch in enumerate(event_sets, start=1):
        by_id = {record["event_id"]: record for record in batch}
        checks.append({"pass": pass_no, "messages": len(batch),
                       "unique_event_ids": len(set(ids[pass_no - 1])),
                       "sample_matches_source": all(by_id.get(identifier) == expected[identifier]
                                                     for identifier in sample_ids)})
    identical = set(ids[0]) == set(ids[1]) == set(expected)
    if any(check["messages"] != ROW_COUNT or check["unique_event_ids"] != ROW_COUNT or
           not check["sample_matches_source"] for check in checks) or not identical:
        raise RuntimeError(f"smoke assertions failed: checks={checks}, identical_ids={identical}")
    return {"status": "passed", "topic": TOPIC, "source_file": str(SOURCE),
            "rows_per_pass": ROW_COUNT, "checks": checks,
            "identical_event_ids_across_passes": identical,
            "random_sample_seed": 20261022, "random_sample_size": len(sample_ids),
            "producer_run_files": [result["result_file"] for result in runs],
            "producer_runs": runs}


def main():
    sample_lock = threading.Lock()
    samples = []
    sampler_error = None
    stop_sampler = threading.Event()

    def sample_loop():
        nonlocal sampler_error
        try:
            while not stop_sampler.is_set():
                sample = stats_sample()
                with sample_lock:
                    samples.append({"sampled_at_unix": time.time(), "containers": sample})
                stop_sampler.wait(1)
        except Exception as exc:
            sampler_error = f"{type(exc).__name__}: {exc}"

    sampler = threading.Thread(target=sample_loop, daemon=True)
    sampler.start()
    result = {"status": "blocked", "topic": TOPIC, "source_file": str(SOURCE)}
    started = time.monotonic()
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(replay_twice)
            try:
                result.update(future.result())
            except Exception as exc:
                result.update({"status": "failed", "error": f"{type(exc).__name__}: {exc}"})
    finally:
        stop_sampler.set()
        sampler.join(timeout=2)
    result["elapsed_seconds"] = time.monotonic() - started
    result["memory_sample_count"] = len(samples)
    result["smoke_status"] = result.get("status")
    if not samples and not sampler_error:
        sampler_error = "RuntimeError: Docker memory sampler collected zero samples"
    if sampler_error:
        result["memory_sampling_error"] = sampler_error
        result["memory_sampling_status"] = "failed"
        result["status"] = "failed"
    else:
        result["memory_sampling_status"] = "passed"
    result_path = Path("results/phase1_smoke.json")
    result_path.parent.mkdir(parents=True, exist_ok=True)
    result_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")

    peaks = {}
    for sample in samples:
        for name, data in sample["containers"].items():
            if name not in peaks or data["current_bytes"] > peaks[name]["peak_current_bytes"]:
                peaks[name] = {"peak_current_bytes": data["current_bytes"],
                               "peak_sample": data["mem_usage"]}
    memory_result = {"status": "sampled" if samples else "failed",
                     "sample_count": len(samples), "sample_duration_seconds": result["elapsed_seconds"],
                     "containers": [{"container": name, **peak} for name, peak in sorted(peaks.items())],
                     "sampling_error": sampler_error}
    memory_path = Path("results/phase1_resource_peak.json")
    memory_path.write_text(json.dumps(memory_result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"smoke": result, "resource_peak": memory_result}, indent=2))
    if not samples:
        raise RuntimeError("Docker memory sampler collected zero samples; see results/phase1_resource_peak.json")
    return 0 if result.get("smoke_status") == "passed" and result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
