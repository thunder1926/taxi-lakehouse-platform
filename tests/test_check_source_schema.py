"""Fixture-only unit tests for source schema drift classification."""

from __future__ import annotations

import importlib.util
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parents[1] / "scripts" / "check_source_schema.py"
SPEC = importlib.util.spec_from_file_location("check_source_schema", MODULE_PATH)
assert SPEC and SPEC.loader
check_source_schema = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_source_schema)

# Small synthetic schema fixtures only; these are not taxi rows or production data.
CONTRACT_FIXTURE = [("pickup_datetime", "string"), ("VendorID", "integer")]


def test_identical_fixture_schema_passes() -> None:
    result = check_source_schema.compare_fields(
        [("pickup_datetime", "string"), ("VendorID", "int32")],
        CONTRACT_FIXTURE,
    )
    assert result["status"] == "identical"
    assert result["exit_failure"] is False


def test_added_fixture_field_is_reported() -> None:
    result = check_source_schema.compare_fields(
        [("pickup_datetime", "string"), ("VendorID", "int32"), ("new_fee", "double")],
        CONTRACT_FIXTURE,
    )
    assert result["added"] == [{"name": "new_fee", "parquet_type": "double"}]
    assert result["exit_failure"] is True


def test_missing_and_case_rename_fixture_fields_are_reported() -> None:
    result = check_source_schema.compare_fields(
        [("Pickup_Datetime", "string")], CONTRACT_FIXTURE
    )
    assert result["missing"] == [{"name": "VendorID", "contract_type": "integer"}]
    assert result["renamed_candidates"] == [
        {"expected_name": "pickup_datetime", "actual_name": "Pickup_Datetime"}
    ]


def test_type_change_respects_fail_on_selection() -> None:
    result = check_source_schema.compare_fields(
        [("pickup_datetime", "string"), ("VendorID", "int64")],
        CONTRACT_FIXTURE,
        fail_on="types",
    )
    assert result["type_changed"] == [
        {
            "name": "VendorID",
            "expected_contract_type": "integer",
            "actual_parquet_type": "int64",
            "effective_event_type": "long",
        }
    ]
    assert result["exit_failure"] is True


def test_unselected_drift_category_does_not_fail() -> None:
    result = check_source_schema.compare_fields(
        [("pickup_datetime", "string"), ("VendorID", "int32"), ("extra", "double")],
        CONTRACT_FIXTURE,
        fail_on="missing",
    )
    assert result["added"]
    assert result["exit_failure"] is False
