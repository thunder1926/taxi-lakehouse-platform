"""Capture one Dagster run status, tags, asset checks, and step failures from GraphQL."""
from __future__ import annotations

import json
import sys
import urllib.request
from datetime import datetime, timezone

URL = "http://localhost:3000/graphql"
QUERY = """
query($id: ID!) {
  runOrError(runId: $id) {
    __typename
    ... on Run {
      runId
      status
      startTime
      endTime
      tags { key value }
      stepStats { stepKey status }
      eventConnection {
        events {
          __typename
          ... on AssetCheckEvaluationEvent {
            evaluation {
              checkName
              success
              severity
              metadataEntries {
                label
                __typename
                ... on IntMetadataEntry { intValue }
                ... on FloatMetadataEntry { floatValue }
                ... on TextMetadataEntry { text }
                ... on BoolMetadataEntry { boolValue }
                ... on JsonMetadataEntry { jsonString }
              }
            }
          }
          ... on ExecutionStepFailureEvent {
            stepKey
            message
            error { message cause { message } }
          }
        }
      }
    }
  }
}
"""


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: phase5_capture_dagster_run.py RUN_ID")
    run_id = sys.argv[1]
    body = json.dumps({"query": QUERY, "variables": {"id": run_id}}).encode()
    request = urllib.request.Request(URL, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        result = json.loads(response.read())
    if result.get("errors"):
        raise RuntimeError(json.dumps(result["errors"]))
    run = result["data"]["runOrError"]
    if run.get("__typename") != "Run":
        raise RuntimeError(json.dumps(run))
    tags = {tag["key"]: tag["value"] for tag in run.get("tags", [])}
    evaluations = []
    failures = []
    for event in run.get("eventConnection", {}).get("events", []):
        if event.get("__typename") == "AssetCheckEvaluationEvent":
            evaluation = event.get("evaluation") or {}
            metadata = {}
            for entry in evaluation.get("metadataEntries", []):
                value = next((entry[key] for key in ("intValue", "floatValue", "text", "boolValue", "jsonString") if entry.get(key) is not None), None)
                metadata[entry["label"]] = value
            evaluations.append({"name": evaluation.get("checkName"), "passed": evaluation.get("success"), "severity": evaluation.get("severity"), "metadata": metadata})
        elif event.get("__typename") == "ExecutionStepFailureEvent":
            error = event.get("error") or {}
            cause = error.get("cause") or {}
            failures.append({"step_key": event.get("stepKey"), "message": event.get("message"), "error": error.get("message"), "cause": cause.get("message")})
    record = {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "run_id": run["runId"],
        "status": run["status"],
        "start_time": run.get("startTime"),
        "end_time": run.get("endTime"),
        "tags": tags,
        "step_stats": run.get("stepStats", []),
        "asset_check_evaluations": evaluations,
        "step_failures": failures,
    }
    print(json.dumps(record, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
