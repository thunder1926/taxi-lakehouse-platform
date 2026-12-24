from scripts.phase4_audit_utils import (
    compare_table,
    duplicate_replay_invariants,
    expected_partition_order,
)


def test_audit_order_is_reverse_chronological_with_outliers_in_middle():
    order = expected_partition_order()
    assert len(order) == 32
    assert order[:16] == [f"2024-01-{day:02d}" for day in range(31, 15, -1)]
    assert order[16] == "outliers"
    assert order[17:] == [f"2024-01-{day:02d}" for day in range(15, 0, -1)]


def test_checksum_comparison_requires_counts_hashes_and_same_columns():
    reference = {"row_count": 10, "business_hash_sum": "123", "business_columns": ["a", "b"]}
    assert compare_table(reference, dict(reference))["identical"] is True
    changed = {**reference, "business_hash_sum": "124"}
    assert compare_table(reference, changed)["identical"] is False
    changed = {**reference, "business_columns": ["b", "a"]}
    assert compare_table(reference, changed)["identical"] is False


def test_duplicate_replay_requires_more_bronze_rows_same_ids_and_same_tables():
    tables = {"silver": {"identical": True}, "fact": {"identical": True}}
    assert duplicate_replay_invariants(100, 125, 100, 100, 25, tables)
    assert not duplicate_replay_invariants(100, 125, 100, 101, 25, tables)
    assert not duplicate_replay_invariants(100, 125, 100, 100, 25, {"fact": {"identical": False}})
