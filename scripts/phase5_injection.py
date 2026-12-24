
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping

from src.quality_gate import evaluate_partition_gate

HARD_RULES = {
    "dropoff_before_pickup",
    "invalid_location_id",
    "pickup_shifted_out_of_month",
    "null_pickup_datetime",
    "null_payment_type",
}


def expected_to_block(case: Mapping[str, Any]) -> bool:
    scenario = case["scenario"]
    severity = case["severity"]
    if severity["kind"] == "fraction_of_rows":
        cutoff = 1 if case.get("expectation_rule_revision") == "held_out_revised_after_v1" and scenario in HARD_RULES else (5 if scenario in HARD_RULES else 20)
        return int(severity["percent"]) >= cutoff
    if scenario == "fare_scale" or scenario == "distance_scale":
        return float(severity["factor"]) >= 1.5
    if scenario == "tip_scale":
        return float(severity["factor"]) >= 2
    if scenario == "row_loss":
        return 100 - int(severity["percent"]) >= 1
    if scenario == "empty_partition":
        return True
    if scenario in {"row_duplication", "clean_control"}:
        return False
    raise ValueError(f"unregistered injection scenario: {scenario}")


def load_expectations(path: str | Path) -> Dict[str, Any]:
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    if document.get("status") != "preregistered":
        raise ValueError("expectations must remain preregistered")
    cases = document.get("cases", [])
    if document.get("case_count") != len(cases) or len({c["case_id"] for c in cases}) != len(cases):
        raise ValueError("expectation case count or IDs are invalid")
    for case in cases:
        revision = document.get("expectation_rule_revision")
        if revision:
            case = {**case, "expectation_rule_revision": revision}
        if case["should_block"] is not expected_to_block(case):
            raise ValueError(f"pre-registered decision does not match written rule: {case['case_id']}")
        if case.get("sample_size") != 20000 or not isinstance(case.get("seed"), int):
            raise ValueError(f"missing seeded 20,000-row sample declaration: {case['case_id']}")
    return document


def evaluate_case(
    metrics: Mapping[str, Any] | None,
    case_id: str,
    expected_count: int,
    thresholds: Mapping[str, Any],
    *,
    override: bool = False,
    override_reason: str | None = None,
) -> Dict[str, Any]:
    """Run the production gate function with demo-specific exact row expectations."""
    case_thresholds = json.loads(json.dumps(thresholds))
    case_thresholds["counts"]["exact_by_partition"] = {
        case_id: {"bronze_distinct_event_ids": expected_count}
    }
    case_thresholds["counts"]["expected_partition_counts"] = {case_id: expected_count}
    return evaluate_partition_gate(
        metrics, case_thresholds, case_id,
        override=override, override_reason=override_reason,
    )


def _severity(case: Mapping[str, Any]) -> float:
    spec = case["severity"]
    if spec["kind"] == "fraction_of_rows":
        return float(spec["percent"])
    if spec["kind"] == "whole_partition_factor":
        return float(spec["factor"])
    if spec["kind"] == "retained_rows_percent":
        return 100.0 - float(spec["percent"])
    if spec["kind"] == "empty_partition":
        return 100.0
    return 0.0


def summarize_matrix(cases: Iterable[Mapping[str, Any]], outcomes: Mapping[str, Mapping[str, Any]]) -> Dict[str, Any]:
    case_list = list(cases)
    missing = [case["case_id"] for case in case_list if case["case_id"] not in outcomes]
    if missing:
        raise ValueError(f"missing matrix outcomes: {missing}")
    false_negatives = []
    false_positives = []
    true_positives = 0
    blocked_by_scenario: Dict[str, List[Mapping[str, Any]]] = {}
    for case in case_list:
        blocked = outcomes[case["case_id"]]["status"] == "blocked"
        if case["should_block"] and blocked:
            true_positives += 1
        elif case["should_block"]:
            false_negatives.append(case["case_id"])
        elif blocked:
            false_positives.append(case["case_id"])
        if blocked:
            blocked_by_scenario.setdefault(case["scenario"], []).append(case)
    scenario_summary = {}
    for scenario in sorted({case["scenario"] for case in case_list}):
        blocked = blocked_by_scenario.get(scenario, [])
        scenario_summary[scenario] = {
            "smallest_severity_that_blocked": min(blocked, key=_severity)["severity"] if blocked else None,
            "blocked_case_count": len(blocked),
            "case_count": sum(case["scenario"] == scenario for case in case_list),
        }
    positives = sum(bool(case["should_block"]) for case in case_list)
    return {
        "scenario_summary": scenario_summary,
        "false_negatives": false_negatives,
        "false_positives": false_positives,
        "true_positives": true_positives,
        "expected_positive_cases": positives,
        "detection_rate": true_positives / positives if positives else None,
    }
