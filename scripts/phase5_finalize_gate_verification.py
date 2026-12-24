"""Assemble and validate the two real gated partition runs and six-table parity result."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
RUNS = {
    "2024-01-15": {
        "path": "results/phase5_gate_2024-01-15_retry.json",
        "failed_attempts": ["results/phase5_gate_2024-01-15_failed_attempt.json"],
    },
    "outliers": {
        "path": "results/phase5_gate_outliers_retry.json",
        "failed_attempts": ["results/phase5_gate_outliers_failed_attempt.json"],
    },
}
COMPARISON_PATH = RESULTS / "phase5_gate_baseline_comparison.json"
OUTPUT_PATH = RESULTS / "phase5_gate_verification.json"


def read_json(path: str | Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def main() -> int:
    partition_results = []
    all_pass = True
    for partition, spec in RUNS.items():
        run = read_json(ROOT / spec["path"])
        gate_events = [event for event in run["asset_check_evaluations"] if event.get("name") == "dq_gate"]
        failed_checks = [event for event in run["asset_check_evaluations"] if not event.get("passed")]
        passed = (
            run.get("status") == "SUCCESS"
            and run.get("tags", {}).get("quality_gate") == "passed"
            and len(gate_events) == 1
            and gate_events[0].get("passed") is True
            and not failed_checks
            and not run.get("step_failures")
        )
        all_pass = all_pass and passed
        partition_results.append({
            "partition_key": partition,
            "job": "dbt_gated_partition_job",
            "run_id": run.get("run_id"),
            "status": run.get("status"),
            "quality_gate": run.get("tags", {}).get("quality_gate"),
            "quality_gate_reasons": run.get("tags", {}).get("quality_gate_reasons"),
            "dq_gate_evaluation": gate_events[0] if len(gate_events) == 1 else None,
            "asset_check_count": len(run.get("asset_check_evaluations", [])),
            "failed_check_count": len(failed_checks),
            "step_failure_count": len(run.get("step_failures", [])),
            "passed": passed,
            "result_file": spec["path"],
            "prior_failed_attempt_files": spec["failed_attempts"],
        })

    comparison = read_json(COMPARISON_PATH)
    table_results = comparison.get("tables", {})
    parity_pass = (
        comparison.get("status") == "passed"
        and len(table_results) == 6
        and all(table.get("matches_baseline") is True for table in table_results.values())
    )
    result = {
        "status": "passed" if all_pass and parity_pass else "failed",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "partitions": partition_results,
        "six_table_baseline_comparison": {
            "status": comparison.get("status"),
            "tables": table_results,
            "result_file": "results/phase5_gate_baseline_comparison.json",
        },
        "all_checks_passed": all_pass,
        "all_six_tables_identical": parity_pass,
        "health_check": "results/phase5_health_check.json",
    }
    OUTPUT_PATH.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"status": result["status"], "partitions": len(partition_results), "all_checks_passed": all_pass, "six_table_parity": parity_pass, "result": str(OUTPUT_PATH.relative_to(ROOT))}))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
