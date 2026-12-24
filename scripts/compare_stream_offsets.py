"""Compare Spark input counts to Kafka offset deltas for a clean replay."""

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PROGRESS = ROOT / "results/phase2_clean_query_progress.jsonl"
CLEAN_RESULT = ROOT / "results/phase2_clean_rerun.json"
OUTPUT = ROOT / "results/phase2_double_count_check.json"
MIN_BATCHES = 20


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--progress", type=Path, help="Spark progress JSONL omitted for size; see docs/PUBLISHING_NOTES.md")
    args = parser.parse_args()
    progress_path = args.progress or DEFAULT_PROGRESS
    if not progress_path.exists():
        raise FileNotFoundError(f"Progress JSONL is omitted for size; supply --progress. See docs/PUBLISHING_NOTES.md: {progress_path}")
    run = json.loads(CLEAN_RESULT.read_text(encoding="utf-8"))
    if run.get("status") != "passed":
        raise RuntimeError(f"clean rerun status is {run.get('status')!r}, expected 'passed'")
    real_ends = {str(k): int(v) for k, v in run["steps"]["real_replay"]["end_offsets"].items()}
    batches = []
    for line_number, line in enumerate(progress_path.read_text(encoding="utf-8").splitlines(), start=1):
        item = json.loads(line)
        source = item.get("sources", [{}])[0]
        start_offsets = source.get("startOffset") or {}
        end_offsets = source.get("endOffset") or {}
        start = start_offsets.get("taxi.trips.raw") or {}
        end = end_offsets.get("taxi.trips.raw") or {}
        if not end:
            continue
        if any(int(end.get(p, -1)) > real_ends[p] for p in real_ends):
            continue
        delta = sum(int(end[p]) - int(start.get(p, 0)) for p in end)
        count = int(item.get("numInputRows", -1))
        batches.append({"line": line_number, "batch_id": int(item["batchId"]),
                        "num_input_rows": count, "kafka_offset_delta": delta,
                        "matches": count == delta,
                        "start_offsets": start, "end_offsets": end,
                        "trigger_execution_ms": item.get("durationMs", {}).get("triggerExecution")})
    consecutive = []
    best = []
    for item in batches:
        if consecutive and item["batch_id"] != consecutive[-1]["batch_id"] + 1:
            if len(consecutive) > len(best):
                best = consecutive
            consecutive = []
        consecutive.append(item)
    if len(consecutive) > len(best):
        best = consecutive
    selected = best[:MIN_BATCHES]
    result = {"status": "passed" if len(best) >= MIN_BATCHES and all(x["matches"] for x in selected) else "failed",
              "comparison": "numInputRows equals sum of per-partition Kafka endOffset-startOffset deltas",
              "required_consecutive_batches": MIN_BATCHES,
              "observed_consecutive_batches": len(best),
              "selected_batch_ids": [x["batch_id"] for x in selected],
              "checked_batches": selected,
              "mismatches": [x for x in selected if not x["matches"]],
              "clean_run_result": "results/phase2_clean_rerun.json",
              "progress_file": str(progress_path)}
    OUTPUT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        failure = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
        OUTPUT.write_text(json.dumps(failure, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(failure, indent=2))
        raise