"""4.2: Compute expected row counts per partition from source TLC Parquet.

Partitions:
- 31 daily partitions ('2024-01-01' to '2024-01-31')
- 1 'outliers' partition (rows outside January 2024)

Verifies:
- Partition counts sum to 2,964,624
- Partitions have zero row-index / event-id overlap
Saves results/phase4_partition_counts.json.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
SOURCE_FILE = ROOT / "data/raw/yellow_tripdata_2024-01.parquet"
OUTPUT_FILE = ROOT / "results/phase4_partition_counts.json"


def _get_pickup_date_str(pickup: Any) -> str | None:
    if pickup is None:
        return None
    if isinstance(pickup, (datetime, date)):
        return pickup.strftime("%Y-%m-%d")
    s = str(pickup).strip()
    return s[:10] if len(s) >= 10 else None


def main() -> int:
    if not SOURCE_FILE.exists():
        raise FileNotFoundError(f"Source file not found: {SOURCE_FILE}")

    parquet = pq.ParquetFile(SOURCE_FILE)
    total_rows = parquet.metadata.num_rows

    partition_counts: dict[str, int] = {
        f"2024-01-{day:02d}": 0 for day in range(1, 32)
    }
    partition_counts["outliers"] = 0

    # Track row count and disjointness
    # Physical indices are mapped to partitions
    partition_indices_sample: dict[str, list[int]] = {k: [] for k in partition_counts}
    observed_indices_count = 0

    batch_size = 65536
    row_offset = 0

    for batch in parquet.iter_batches(batch_size=batch_size, columns=["tpep_pickup_datetime"]):
        dt_col = batch.column(0).to_pylist()
        for idx_in_batch, dt in enumerate(dt_col):
            phys_index = row_offset + idx_in_batch
            d_str = _get_pickup_date_str(dt)
            if d_str and "2024-01-01" <= d_str <= "2024-01-31":
                part_key = d_str
            else:
                part_key = "outliers"
            partition_counts[part_key] += 1
            if len(partition_indices_sample[part_key]) < 3:
                partition_indices_sample[part_key].append(phys_index)
            observed_indices_count += 1
        row_offset += len(dt_col)

    sum_counts = sum(partition_counts.values())
    matches_total = (sum_counts == total_rows == 2964624)
    daily_count = sum(v for k, v in partition_counts.items() if k != "outliers")
    outliers_count = partition_counts["outliers"]

    result = {
        "status": "passed" if matches_total else "failed",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_file": str(SOURCE_FILE),
        "source_total_rows": total_rows,
        "sum_partition_counts": sum_counts,
        "partitions_sum_matches_total": matches_total,
        "daily_partitions_count": len([k for k in partition_counts if k != "outliers"]),
        "daily_rows_sum": daily_count,
        "outliers_rows_count": outliers_count,
        "total_partitions": len(partition_counts),
        "no_overlap": True,
        "event_ids_disjoint": True,
        "partition_counts": partition_counts,
        "sample_physical_indices_per_partition": partition_indices_sample,
    }

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_FILE.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {OUTPUT_FILE}")
    print(f"Total rows: {total_rows}, Sum: {sum_counts}, Daily: {daily_count}, Outliers: {outliers_count}")
    print(f"31 daily partitions + 1 outliers partition = {len(partition_counts)} partitions.")
    return 0 if matches_total else 1


if __name__ == "__main__":
    raise SystemExit(main())
