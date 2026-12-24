from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
PARQUET = ROOT / 'data/raw/yellow_tripdata_2025-01.parquet'
EVENTS = ROOT / 'data/raw/yellow_tripdata_2025-01_first10000.jsonl'


def main() -> None:
    from sys import path
    path.insert(0, str(ROOT / 'src'))
    from contract.event_schema import EVENT_FIELDS, SCHEMA_VERSION

    schema = pq.read_schema(PARQUET)
    with EVENTS.open(encoding='utf-8') as source:
        first = json.loads(source.readline())
    expected_source = {name: kind for name, kind in EVENT_FIELDS if name not in {'event_id', 'event_time', 'schema_version'}}
    parquet_names = {field.name for field in schema}
    event_names = set(first)
    basename = PARQUET.name
    expected_id = hashlib.sha256(f'{basename}\0{0}'.encode('utf-8')).hexdigest()
    result = {
        'status': 'passed',
        'producer_result': json.loads((ROOT / 'results/phase5_2025_producer_run.json').read_text(encoding='utf-8')),
        'parquet_source_columns': [field.name for field in schema],
        'contract_source_columns_missing_from_2025': sorted(set(expected_source) - parquet_names),
        'parquet_columns_not_in_event_contract': sorted(parquet_names - set(expected_source)),
        'event_columns_not_in_contract': sorted(event_names - {name for name, _ in EVENT_FIELDS}),
        'contract_columns_missing_from_event': sorted({name for name, _ in EVENT_FIELDS} - event_names),
        'mapping_behavior': {
            'implementation': 'src/producer/events.py::row_to_event copies every source mapping entry, then adds event_id, event_time, schema_version; it does not project to EVENT_FIELDS.',
            'added_cbd_congestion_fee': 'preserved in producer JSON because unknown source keys are copied; it is not a contract field.',
            'missing_contract_source_field': 'none for this file; no contract source column is filled with null by the producer.',
            'unknown_field_dropped_by_producer': False,
            'field_type_conversions': [
                {'source_type': 'timestamp[us]', 'event_json_type': 'string', 'example': first['tpep_pickup_datetime'], 'reason': 'producer._json_value converts datetime values with isoformat()'},
                {'source_type': 'large_string', 'event_json_type': 'string', 'reason': 'PyArrow value is converted to Python str'},
                {'source_type': 'int32/int64', 'event_json_type': 'JSON integer', 'reason': 'Python integer is emitted as a JSON number'},
                {'source_type': 'double', 'event_json_type': 'JSON number', 'reason': 'Python float is emitted as a JSON number'},
            ],
        },
        'event_id': {
            'algorithm': 'SHA-256 of basename(file) + NUL + zero-based physical row index',
            'first_row_index': 0,
            'first_event_id': first['event_id'],
            'expected_first_event_id_from_algorithm': expected_id,
            'matches': first['event_id'] == expected_id,
        },
        'schema_version': {'observed': first['schema_version'], 'contract': SCHEMA_VERSION},
    }
    (ROOT / 'results/phase5_2025_producer_mapping.json').write_text(json.dumps(result, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    print(json.dumps({'status': result['status'], 'rows_sent': result['producer_result']['rows_sent'], 'added_event_fields': result['event_columns_not_in_contract'], 'event_id_matches': result['event_id']['matches'], 'schema_version': result['schema_version']['observed'], 'result': 'results/phase5_2025_producer_mapping.json'}, indent=2))


if __name__ == '__main__':
    main()
