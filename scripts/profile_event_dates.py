"""Count actual days(event_time) partitions in the real January 2024 source."""

import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pyarrow.parquet as pq

SOURCE = Path("data/raw/yellow_tripdata_2024-01.parquet")


def main():
    counts = Counter()
    rows = 0
    for batch in pq.ParquetFile(SOURCE).iter_batches(columns=["tpep_pickup_datetime"], batch_size=65536):
        for value in batch.column(0).to_pylist():
            rows += 1
            if value is None:
                counts[None] += 1
            else:
                counts[value.date().isoformat() if isinstance(value, datetime) else value.isoformat()] += 1
    valid = [value for value in counts if value is not None]
    jan = [value for value in valid if value.startswith("2024-01-")]
    result = {
        "status": "passed",
        "source_file": str(SOURCE),
        "source_rows": rows,
        "partition_transform": "days(event_time), where event_time maps from tpep_pickup_datetime",
        "nonnull_date_partition_count": len(valid),
        "null_event_time_rows": counts.get(None, 0),
        "january_2024_partition_count": len(jan),
        "outside_january_dates": {value: counts[value] for value in sorted(valid) if not value.startswith("2024-01-")},
        "date_partition_row_counts": {value: counts[value] for value in sorted(valid)},
        "small_file_effect_note": "A day partition is created for each distinct event date; the source distribution is in this result. Small-file impact is measured in phase2_compaction.json after streaming.",
    }
    path = Path("results/phase2_event_date_partitions.json")
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
