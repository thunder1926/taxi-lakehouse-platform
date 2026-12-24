"""Extract a labelled 100-row test fixture from the real TLC Parquet file."""

from pathlib import Path
import json
import pyarrow.parquet as pq
import pyarrow as pa


source = Path("data/raw/yellow_tripdata_2024-01.parquet")
target = Path("tests/fixtures/yellow_tripdata_2024-01-first-100.parquet")
parquet = pq.ParquetFile(source)
table = pa.Table.from_batches([next(parquet.iter_batches(batch_size=100))]).slice(0, 100)
target.parent.mkdir(parents=True, exist_ok=True)
pq.write_table(table, target, compression="zstd")
result = {"source": str(source), "fixture": str(target), "rows": table.num_rows,
          "labelled_as": "real_data_test_fixture"}
Path("results").mkdir(parents=True, exist_ok=True)
Path("results/fixture_manifest.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
print(json.dumps(result))
