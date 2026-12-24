
from pathlib import Path
from scripts.phase5_injection import expected_to_block, load_expectations, summarize_matrix


def test_registered_phase5_injection_expectations_match_written_rules():
    path = Path(__file__).parents[1] / "results/phase5_injection_expectations.json"
    document = load_expectations(path)
    assert document["case_count"] == 45
    assert all(case["should_block"] is expected_to_block(case) for case in document["cases"])


def test_injection_matrix_summary_counts_false_positive_and_negative():
    cases = [
        {"case_id": "a", "scenario": "dropoff_before_pickup", "severity": {"kind": "fraction_of_rows", "percent": 1}, "should_block": False},
        {"case_id": "b", "scenario": "dropoff_before_pickup", "severity": {"kind": "fraction_of_rows", "percent": 5}, "should_block": True},
        {"case_id": "c", "scenario": "clean_control", "severity": {"kind": "unmodified"}, "should_block": False},
    ]
    outcomes = {"a": {"status": "blocked"}, "b": {"status": "passed"}, "c": {"status": "passed"}}
    summary = summarize_matrix(cases, outcomes)
    assert summary["false_positives"] == ["a"]
    assert summary["false_negatives"] == ["b"]
    assert summary["detection_rate"] == 0.0
    assert summary["scenario_summary"]["dropoff_before_pickup"]["smallest_severity_that_blocked"]["percent"] == 1


from scripts.phase5_propose_thresholds import propose_v2
from scripts.phase5_injection_runner import scaled_trip_distance_projection


def test_v2_proposal_is_posthoc_and_leaves_input_thresholds_unchanged():
    defaults = {
        "rates": {
            "absolute_floor": 0.001,
            "quarantine_rate": {"threshold": 0.001, "rule": "v1"},
            "flag_rate_null_or_zero_passenger_count": {"threshold": 0.4, "rule": "v1"},
            "flag_rate_negative_fare_amount": {"threshold": 0.05, "rule": "v1"},
            "null_rate_payment_type": {"threshold": 0.001, "rule": "v1"},
        },
        "drift": {name: {"median": 2.0, "allowed_relative_deviation": 1.0} for name in ("mean_fare_amount", "mean_trip_distance", "mean_tip_pct", "mean_duration_minutes")},
    }
    metrics = [
        {"partition_key": f"clean_control_seed_{i}", "mean_fare_amount": 10.0 + i, "mean_trip_distance": 2.0 + i, "mean_tip_pct": 0.2 + i * 0.01, "mean_duration_minutes": 15.0 + i, "aggregate_tip_rate": 0.18 + i * 0.01}
        for i in (1, 2, 3)
    ]
    proposed = propose_v2(defaults, metrics)
    assert defaults["rates"]["quarantine_rate"]["threshold"] == 0.001
    assert proposed["rates"]["quarantine_rate"]["threshold"] == 0.0005
    assert proposed["rates"]["absolute_floor"] == 0.001
    assert proposed["proposal"]["chosen_after_viewing_v1_matrix"] is True
    assert proposed["proposal"]["expectations_changed"] is False
    assert abs(proposed["extra_drift"]["aggregate_tip_rate"]["median"] - 0.20) < 1e-12



def test_demo_dbt_schema_overrides_are_explicit_and_default_safe():
    root = Path(__file__).parents[1]
    sources = (root / "dbt/models/sources.yml").read_text(encoding="utf-8")
    schema_macro = (root / "dbt/macros/generate_schema_name.sql").read_text(encoding="utf-8")
    partition_macro = (root / "dbt/macros/dq_partition.sql").read_text(encoding="utf-8")
    assert "bronze_source_schema" in sources and "'bronze'" in sources
    assert "demo_target_schemas" in schema_macro and "demo_" in schema_macro
    assert "demo_partition_key" in partition_macro


def test_held_out_expectations_use_registered_revised_rule():
    path = Path(__file__).parents[1] / "results/phase5_validation_expectations.json"
    document = load_expectations(path)
    assert document["case_count"] == 39
    hard_one_percent = next(case for case in document["cases"] if case["case_id"] == "dropoff_before_pickup_1pct")
    flag_five_percent = next(case for case in document["cases"] if case["case_id"] == "negative_fare_amount_5pct")
    assert hard_one_percent["should_block"] is True
    assert flag_five_percent["should_block"] is False


def test_distance_scale_injection_projects_scaled_trip_distance():
    projection = scaled_trip_distance_projection({"distance_scale_x10": 10.0})
    assert "when demo_partition_key = 'distance_scale_x10'" in projection
    assert "cast(trip_distance as double) * 10.0" in projection
    assert projection.endswith("as trip_distance")
