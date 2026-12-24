"""Run just the unpartitioned reference-data Dagster job and record its evidence."""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from phase4_backfill_runner import gql, launch_job, preflight

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "results/phase4_reference_step_retry.json"


def main() -> int:
    result: dict = {
        "status": "running",
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "job": "reference_data_job",
        "step": "dbt_taxi_assets",
        "purpose": "Re-run only the failed reference-dimension dbt asset step after cautious indirect selection fix.",
    }
    OUTPUT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    try:
        result["docker_mem_total_bytes"] = preflight()
        run = launch_job("reference_data_job")
        run_id = run["run_id"]
        log_data = gql("""query($id:ID!){logsForRun(runId:$id,limit:1000){... on EventConnection{events{__typename ... on LogMessageEvent{message stepKey} ... on ExecutionStepFailureEvent{message stepKey error{message}}}}}}""", {"id": run_id})["logsForRun"]
        result.update({
            "run": run,
            "dbt_commands": [event["message"] for event in log_data["events"]
                             if event.get("__typename") == "LogMessageEvent"
                             and event.get("message", "").startswith("Running dbt command:")],
            "failure_events": [event for event in log_data["events"]
                               if event.get("__typename") == "ExecutionStepFailureEvent"],
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        })
        result["status"] = "passed" if run["status"] == "SUCCESS" else "failed"
        OUTPUT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
        return 0 if result["status"] == "passed" else 1
    except Exception as exc:
        result.update({"status": "error", "error": f"{type(exc).__name__}: {exc}",
                       "finished_at_utc": datetime.now(timezone.utc).isoformat()})
        OUTPUT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(result["error"], file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
