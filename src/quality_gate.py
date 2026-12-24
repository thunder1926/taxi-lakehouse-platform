"""Pure evaluation logic for partition-level taxi data-quality gates."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional


COUNT_METRICS = (
    "classified_rows",
    "bronze_distinct_event_ids",
    "silver_rows",
    "quarantine_rows",
    "silver_plus_quarantine_rows",
    "violation_count_null_pickup_datetime",
    "violation_count_null_dropoff_datetime",
    "violation_count_dropoff_before_pickup",
    "violation_count_trip_duration_over_24h",
    "violation_count_pickup_outside_january_2024",
    "violation_count_negative_trip_distance",
    "violation_count_absurd_trip_distance",
    "violation_count_null_or_missing_pickup_location",
    "violation_count_null_or_missing_dropoff_location",
    "flag_count_zero_trip_distance",
    "flag_count_null_or_zero_passenger_count",
    "flag_count_negative_fare_amount",
    "flag_count_negative_total_amount",
    "flag_count_negative_tip_amount",
    "flag_count_negative_tolls_amount",
    "null_count_pickup_datetime",
    "null_count_dropoff_datetime",
    "null_count_pickup_location_id",
    "null_count_dropoff_location_id",
    "null_count_payment_type",
)

RATE_METRICS = (
    "quarantine_rate",
    "flag_rate_zero_trip_distance",
    "flag_rate_null_or_zero_passenger_count",
    "flag_rate_negative_fare_amount",
    "flag_rate_negative_total_amount",
    "flag_rate_negative_tip_amount",
    "flag_rate_negative_tolls_amount",
    "null_rate_pickup_datetime",
    "null_rate_dropoff_datetime",
    "null_rate_pickup_location_id",
    "null_rate_dropoff_location_id",
    "null_rate_payment_type",
)

DRIFT_METRICS = (
    "mean_fare_amount",
    "mean_trip_distance",
    "mean_tip_pct",
    "mean_duration_minutes",
)


def _reason(metric: str, observed: Any, threshold: Any, rule: str) -> Dict[str, Any]:
    return {
        "metric": metric,
        "observed": observed,
        "threshold": threshold,
        "rule": rule,
    }


def evaluate_partition_gate(
    metric_row: Optional[Mapping[str, Any]],
    thresholds: Mapping[str, Any],
    partition_key: str,
    *,
    override: bool = False,
    override_reason: Optional[str] = None,
) -> Dict[str, Any]:
    """Evaluate exact-count, rate, and relative-drift rules for one partition."""
    reasons: List[Dict[str, Any]] = []
    if metric_row is None:
        reasons.append(_reason("partition_row_count", 0, 1, "exactly one metric row is required"))
        row: Mapping[str, Any] = {}
    else:
        row = metric_row

    exact_by_partition = thresholds["counts"]["exact_by_partition"]
    expected = exact_by_partition.get(partition_key)
    if expected is None:
        reasons.append(_reason("partition_key", partition_key, sorted(exact_by_partition), "partition must have a baseline"))
        expected = {}
    for metric in COUNT_METRICS:
        if metric not in expected:
            continue
        observed = row.get(metric)
        target = expected[metric]
        if observed is None or int(observed) != int(target):
            reasons.append(_reason(metric, observed, target, "exact per-partition count"))

    expected_bronze = thresholds["counts"]["expected_partition_counts"].get(partition_key)
    observed_bronze = row.get("bronze_distinct_event_ids")
    if expected_bronze is not None and observed_bronze != expected_bronze:
        reasons.append(_reason("bronze_distinct_event_ids", observed_bronze, expected_bronze, "must equal phase4_partition_counts.json"))

    if metric_row is not None:
        silver = row.get("silver_rows")
        quarantine = row.get("quarantine_rows")
        bronze = row.get("bronze_distinct_event_ids")
        if silver is None or quarantine is None or bronze is None or int(silver) + int(quarantine) != int(bronze):
            reasons.append(
                _reason(
                    "silver_plus_quarantine_rows",
                    None if silver is None or quarantine is None else int(silver) + int(quarantine),
                    bronze,
                    "silver rows plus quarantine rows must equal bronze distinct event IDs",
                )
            )

    if partition_key == "outliers":
        outliers = thresholds.get("outliers")
        if outliers is None:
            outliers = thresholds["counts"]["outliers_expectations"]
        for metric in ("bronze_distinct_event_ids", "silver_rows", "quarantine_rows"):
            observed = row.get(metric)
            target = outliers[metric]
            if observed is None or int(observed) != int(target):
                reasons.append(_reason(metric, observed, target, "outliers partition expectation"))
    else:
        for metric in RATE_METRICS:
            spec = thresholds["rates"][metric]
            observed = row.get(metric)
            if observed is None or float(observed) > float(spec["threshold"]):
                reasons.append(_reason(metric, observed, spec["threshold"], spec["rule"]))
        for metric in DRIFT_METRICS:
            spec = thresholds["drift"][metric]
            observed = row.get(metric)
            median = float(spec["median"])
            tolerance = float(spec["allowed_relative_deviation"])
            if observed is None:
                reasons.append(_reason(metric, None, {"median": median, "allowed_relative_deviation": tolerance}, "relative deviation from daily median"))
                continue
            relative_deviation = abs(float(observed) - median) / max(abs(median), float(thresholds["drift"]["relative_denominator_floor"]))
            if relative_deviation > tolerance:
                reasons.append(
                    _reason(
                        metric,
                        {"value": float(observed), "relative_deviation": relative_deviation},
                        {"median": median, "allowed_relative_deviation": tolerance},
                        "relative deviation from daily median",
                    )
                )

    for metric, spec in thresholds.get("extra_rates", {}).items():
        observed = row.get(metric)
        threshold = spec["threshold"]
        if observed is None or float(observed) > float(threshold):
            reasons.append(_reason(metric, observed, threshold, spec.get("rule", "demo-only rate threshold")))

    for metric, spec in thresholds.get("extra_drift", {}).items():
        observed = row.get(metric)
        median = float(spec["median"])
        tolerance = float(spec["allowed_relative_deviation"])
        if observed is None:
            reasons.append(_reason(metric, None, {"median": median, "allowed_relative_deviation": tolerance}, spec.get("rule", "demo-only relative drift threshold")))
            continue
        relative_deviation = abs(float(observed) - median) / max(abs(median), float(thresholds["drift"]["relative_denominator_floor"]))
        if relative_deviation > tolerance:
            reasons.append(_reason(metric, {"value": float(observed), "relative_deviation": relative_deviation}, {"median": median, "allowed_relative_deviation": tolerance}, spec.get("rule", "demo-only relative drift threshold")))
    normalized_reason = (override_reason or "").strip()
    if override and not normalized_reason:
        reasons.append(_reason("override_reason", normalized_reason, "non-empty string", "override requires an explicit reason"))
        status = "blocked"
    elif override:
        status = "overridden"
    else:
        status = "blocked" if reasons else "passed"

    return {
        "status": status,
        "partition_key": partition_key,
        "override": bool(override and status == "overridden"),
        "override_reason": normalized_reason if status == "overridden" else None,
        "reasons": reasons,
    }
