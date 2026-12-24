"""Summarize timed validation operations by Phase 0 task."""
import json
from collections import defaultdict
from pathlib import Path

root = Path(__file__).resolve().parents[1]
details = json.loads((root / "docs" / "phase0_validation_times.json").read_text(encoding="utf-8-sig"))
totals = defaultdict(float)
for validation in details["validations"]:
    totals[validation["task"]] += validation["elapsed_seconds"]
summary = {
    "scope": "sum of scripted functional validation commands only; excludes image pulls, package installs, and service setup",
    "task_validation_seconds": dict(sorted(totals.items())),
}
output = root / "docs" / "phase0_task_times.json"
output.write_text(json.dumps(summary, indent=2), encoding="utf-8")
print(json.dumps(summary, indent=2))
