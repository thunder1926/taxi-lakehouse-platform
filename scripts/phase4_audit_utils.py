"""Pure helpers shared by Phase 4 result recorders and their unit tests."""

def expected_partition_order():
    return ([f"2024-01-{day:02d}" for day in range(31, 15, -1)]
            + ["outliers"]
            + [f"2024-01-{day:02d}" for day in range(15, 0, -1)])


def compare_table(reference, actual):
    row_match = reference["row_count"] == actual["row_count"]
    hash_match = reference["business_hash_sum"] == actual["business_hash_sum"]
    columns_match = reference["business_columns"] == actual["business_columns"]
    return {
        "baseline_row_count": reference["row_count"],
        "actual_row_count": actual["row_count"],
        "row_count_match": row_match,
        "baseline_business_hash_sum": reference["business_hash_sum"],
        "actual_business_hash_sum": actual["business_hash_sum"],
        "business_hash_match": hash_match,
        "business_columns_match": columns_match,
        "identical": row_match and hash_match and columns_match,
    }


def duplicate_replay_invariants(before_rows, after_rows, before_event_ids,
                                after_event_ids, expected_added_rows,
                                table_comparisons):
    return (after_rows - before_rows == expected_added_rows
            and after_event_ids == before_event_ids
            and all(row["identical"] for row in table_comparisons.values()))
