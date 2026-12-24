import json
from pathlib import Path
import pyarrow.parquet as pq
import pyarrow.compute as pc

path = Path(__file__).resolve().parents[1] / 'data' / 'raw' / 'yellow_tripdata_2024-01.parquet'
table = pq.read_table(path)
rows = table.num_rows
null_rates = {}
for name, col in zip(table.schema.names, table.columns):
    null_count = col.null_count
    null_rates[name] = null_count / rows if rows else None
pickup_name = 'tpep_pickup_datetime'
pickup = table[pickup_name].combine_chunks()
valid = pc.drop_null(pickup)
profile = {
    'source_file': str(path),
    'row_count': rows,
    'schema': str(table.schema),
    'null_rate_per_column': null_rates,
    'pickup_datetime_min': str(pc.min(valid).as_py()) if len(valid) else None,
    'pickup_datetime_max': str(pc.max(valid).as_py()) if len(valid) else None,
}
print(json.dumps(profile, indent=2, default=str))
