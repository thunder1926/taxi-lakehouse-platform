"""Measure one additional producer offer rate to check for a throughput plateau."""
import json
import argparse
from datetime import datetime, timezone
from pathlib import Path

import phase2_benchmark as benchmark

parser = argparse.ArgumentParser()
parser.add_argument("--rate", type=int, default=20000)
parser.add_argument("--rows", type=int, default=100000)
ARGS = parser.parse_args()
RATE = ARGS.rate
ROWS = ARGS.rows


def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def main():
    output = Path(f"results/phase2_saturation_probe_{RATE}_{ROWS}.json")
    sampler = benchmark.Sampler()
    result = {"status": "running", "requested_rate_rows_per_second": RATE,
              "rows_requested": ROWS, "machine_source": "results/phase2_machine_spec.json",
              "note": "This is an additional plateau probe after the serialized 2.7 benchmark."}
    sampler.start()
    start = now_utc()
    start_offsets = benchmark.kafka_end_offsets()
    try:
        proc = benchmark.compose_producer(RATE, ROWS)
        producer_end = now_utc()
        if proc.returncode:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip())
        producer = benchmark.producer_result(proc.stdout)
        caught_up = benchmark.wait_until_caught_up()
        if caught_up["status"] != "passed":
            raise RuntimeError(caught_up["error"])
        end = now_utc()
        end_offsets = benchmark.kafka_end_offsets()
        result.update({"start_utc": start, "producer_end_utc": producer_end,
                       "end_utc": end, "start_kafka_end_offsets": start_offsets,
                       "final_kafka_end_offsets": end_offsets, "producer": producer,
                       "kafka_offset_delta_rows": benchmark.offset_delta(start_offsets, end_offsets),
                       "catch_up": caught_up,
                       "query_progress": benchmark.progress_between(start, end)})
        elapsed = (datetime.fromisoformat(end.replace("Z", "+00:00")) -
                   datetime.fromisoformat(start.replace("Z", "+00:00"))).total_seconds()
        result["sustained_rows_per_second"] = result["kafka_offset_delta_rows"] / elapsed
        result["sampler_sample_count"] = len(sampler.samples)
        result["peak_container_memory"] = sampler.finish()
        if result["sampler_sample_count"] == 0:
            raise RuntimeError("Docker memory/lag sampler collected zero samples")
        result["status"] = "passed" if result["kafka_offset_delta_rows"] == ROWS and producer["rows_sent"] == ROWS else "failed"
        if result["status"] == "failed":
            result["error"] = f"producer rows={producer['rows_sent']}, Kafka offset delta={result['kafka_offset_delta_rows']}, expected={ROWS}"
        if result["status"] == "passed" and ROWS == 1000000:
            result["latency"] = benchmark.measure_latency(start, producer_end)
            throughput_path = Path("results/phase2_throughput.json")
            throughput = json.loads(throughput_path.read_text(encoding="utf-8"))
            throughput["best_rate_large_run"] = result
            throughput["best_measured_requested_rate_rows_per_second"] = RATE
            throughput_path.write_text(json.dumps(throughput, indent=2) + "\n", encoding="utf-8")
    except Exception as exc:
        if sampler.thread.is_alive():
            try:
                result["sampler_sample_count"] = len(sampler.samples)
                result["peak_container_memory"] = sampler.finish()
            except Exception as sample_exc:
                result["sampling_error"] = f"{type(sample_exc).__name__}: {sample_exc}"
        result["status"] = "failed"
        result["error"] = f"{type(exc).__name__}: {exc}"
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
