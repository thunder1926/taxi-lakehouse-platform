from __future__ import annotations

import copy

import pytest

from src.quality_gate import COUNT_METRICS, DRIFT_METRICS, RATE_METRICS, evaluate_partition_gate
from scripts.phase5_injection import evaluate_case


@pytest.fixture
def gate_fixture():
    daily = {"2024-01-15": {metric: 0 for metric in COUNT_METRICS}}
    daily["2024-01-15"].update(
        {
            "classified_rows": 100,
            "bronze_distinct_event_ids": 100,
            "silver_rows": 99,
            "quarantine_rows": 1,
            "silver_plus_quarantine_rows": 100,
        }
    )
    outliers = {metric: 0 for metric in COUNT_METRICS}
    outliers.update(
        {
            "classified_rows": 18,
            "bronze_distinct_event_ids": 18,
            "silver_rows": 0,
            "quarantine_rows": 18,
            "silver_plus_quarantine_rows": 18,
            "violation_count_pickup_outside_january_2024": 18,
        }
    )
    exact = {**daily, "outliers": outliers}
    thresholds = {
        "counts": {
            "exact_by_partition": exact,
            "expected_partition_counts": {"2024-01-15": 100, "outliers": 18},
            "outliers_expectations": {"bronze_distinct_event_ids": 18, "silver_rows": 0, "quarantine_rows": 18},
        },
        "rates": {
            metric: {"observed_max": 0.002, "threshold": 0.006, "rule": "max(3 * observed maximum, 0.001)"}
            for metric in RATE_METRICS
        },
        "drift": {
            "relative_denominator_floor": 1e-12,
            **{
                metric: {"median": 1.0, "max_relative_deviation": 0.02, "allowed_relative_deviation": 0.08}
                for metric in DRIFT_METRICS
            },
        },
        "outliers": {
            "bronze_distinct_event_ids": 18,
            "silver_rows": 0,
            "quarantine_rows": 18,
        },
    }
    daily_row = copy.deepcopy(daily["2024-01-15"])
    daily_row.update({metric: 0.0 for metric in RATE_METRICS})
    daily_row["quarantine_rate"] = 0.005
    daily_row.update({metric: 1.0 for metric in DRIFT_METRICS})
    outlier_row = copy.deepcopy(outliers)
    outlier_row.update({metric: 0.0 for metric in RATE_METRICS})
    outlier_row["quarantine_rate"] = 1.0
    outlier_row.update({metric: None for metric in DRIFT_METRICS})
    return thresholds, daily_row, outlier_row


def test_passing_partition(gate_fixture):
    thresholds, daily_row, _ = gate_fixture
    result = evaluate_partition_gate(daily_row, thresholds, "2024-01-15")
    assert result["status"] == "passed"
    assert result["reasons"] == []


def test_outliers_partition_uses_its_explicit_expectations(gate_fixture):
    thresholds, _, outlier_row = gate_fixture
    result = evaluate_partition_gate(outlier_row, thresholds, "outliers")
    assert result["status"] == "passed"
    assert result["reasons"] == []


@pytest.mark.parametrize(
    ("metric", "value", "reason_metric"),
    [
        ("bronze_distinct_event_ids", 101, "bronze_distinct_event_ids"),
        ("violation_count_absurd_trip_distance", 1, "violation_count_absurd_trip_distance"),
        ("flag_count_negative_fare_amount", 1, "flag_count_negative_fare_amount"),
        ("flag_rate_negative_fare_amount", 0.02, "flag_rate_negative_fare_amount"),
        ("null_rate_payment_type", 0.02, "null_rate_payment_type"),
        ("mean_fare_amount", 1.2, "mean_fare_amount"),
        ("quarantine_rows", 0, "quarantine_rows"),
    ],
)
def test_metric_breaches_return_metric_observed_and_threshold(gate_fixture, metric, value, reason_metric):
    thresholds, daily_row, _ = gate_fixture
    row = copy.deepcopy(daily_row)
    row[metric] = value
    result = evaluate_partition_gate(row, thresholds, "2024-01-15")
    assert result["status"] == "blocked"
    reason = next(item for item in result["reasons"] if item["metric"] == reason_metric)
    assert reason["observed"] is not None
    assert reason["threshold"] is not None


def test_invariant_breach_reports_silver_plus_quarantine(gate_fixture):
    thresholds, daily_row, _ = gate_fixture
    row = copy.deepcopy(daily_row)
    row["quarantine_rows"] = 2
    result = evaluate_partition_gate(row, thresholds, "2024-01-15")
    assert result["status"] == "blocked"
    reason = next(item for item in result["reasons"] if item["metric"] == "silver_plus_quarantine_rows")
    assert reason["observed"] == 101
    assert reason["threshold"] == 100


def test_override_requires_reason_and_records_override(gate_fixture):
    thresholds, daily_row, _ = gate_fixture
    breached = copy.deepcopy(daily_row)
    breached["flag_rate_negative_fare_amount"] = 0.02

    missing_reason = evaluate_partition_gate(breached, thresholds, "2024-01-15", override=True)
    assert missing_reason["status"] == "blocked"
    assert any(reason["metric"] == "override_reason" for reason in missing_reason["reasons"])

    overridden = evaluate_partition_gate(
        breached,
        thresholds,
        "2024-01-15",
        override=True,
        override_reason="approved exception for data-quality investigation",
    )
    assert overridden["status"] == "overridden"
    assert overridden["override_reason"] == "approved exception for data-quality investigation"
    assert any(reason["metric"] == "flag_rate_negative_fare_amount" for reason in overridden["reasons"])


def test_optional_demo_extra_rate_and_drift_thresholds_report_reasons(gate_fixture):
    thresholds, daily_row, _ = gate_fixture
    thresholds["extra_rates"] = {"violation_rate_dropoff_before_pickup": {"threshold": 0.03}}
    thresholds["extra_drift"] = {"aggregate_tip_rate": {"median": 0.2, "allowed_relative_deviation": 0.25}}
    row = copy.deepcopy(daily_row)
    row["violation_rate_dropoff_before_pickup"] = 0.05
    row["aggregate_tip_rate"] = 0.5
    result = evaluate_partition_gate(row, thresholds, "2024-01-15")
    assert result["status"] == "blocked"
    assert {item["metric"] for item in result["reasons"]} >= {"violation_rate_dropoff_before_pickup", "aggregate_tip_rate"}


def test_demo_evaluate_case_forwards_explicit_override_reason(gate_fixture):
    thresholds, daily_row, _ = gate_fixture
    daily_row["flag_rate_negative_fare_amount"] = 0.02
    result = evaluate_case(
        daily_row, "2024-01-15", 100, thresholds,
        override=True, override_reason="approved demo validation",
    )
    assert result["status"] == "overridden"
    assert result["override_reason"] == "approved demo validation"
