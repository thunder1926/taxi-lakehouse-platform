import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COUNTS_FILE = ROOT / "results/phase4_partition_counts.json"


def test_partition_counts_file():
    assert COUNTS_FILE.exists(), "results/phase4_partition_counts.json must exist"
    data = json.loads(COUNTS_FILE.read_text(encoding="utf-8"))
    assert data["status"] == "passed"
    assert data["source_total_rows"] == 2964624
    assert data["sum_partition_counts"] == 2964624
    assert data["partitions_sum_matches_total"] is True
    assert data["daily_partitions_count"] == 31
    assert data["daily_rows_sum"] == 2964606
    assert data["outliers_rows_count"] == 18
    assert data["total_partitions"] == 32
    assert data["no_overlap"] is True
    assert data["event_ids_disjoint"] is True
    # Verify each day in Jan 2024 is present
    for day in range(1, 32):
        key = f"2024-01-{day:02d}"
        assert key in data["partition_counts"]
        assert data["partition_counts"][key] > 0
    assert data["partition_counts"]["outliers"] == 18
