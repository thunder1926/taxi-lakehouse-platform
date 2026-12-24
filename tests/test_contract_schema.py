from pathlib import Path

import pyarrow.parquet as pq
import pyarrow as pa

from contract.event_schema import EVENT_FIELDS, EVENT_FIELD_NAMES, SPARK_TYPES
from producer.replay import iter_events


def test_producer_mapping_and_spark_contract_match_real_tlc_fixture():
    fixture = Path("tests/fixtures/yellow_tripdata_2024-01-first-100.parquet")
    source_names = tuple(pq.ParquetFile(fixture).schema_arrow.names)
    expected = source_names + ("event_id", "event_time", "schema_version")
    assert EVENT_FIELD_NAMES == expected
    assert set(SPARK_TYPES) == set(EVENT_FIELD_NAMES)
    _, event = next(iter_events(fixture, end_row=1))
    assert tuple(event) == EVENT_FIELD_NAMES
    assert all(kind in {"string", "integer", "long", "double"} for _, kind in EVENT_FIELDS)
    arrow_to_contract = {
        pa.int32(): "integer",
        pa.int64(): "long",
        pa.float64(): "double",
        pa.string(): "string",
        pa.large_string(): "string",
    }
    actual_types = {}
    for field in pq.ParquetFile(fixture).schema_arrow:
        actual_types[field.name] = "string" if pa.types.is_timestamp(field.type) else arrow_to_contract[field.type]
    actual_types.update({"event_id": "string", "event_time": "string", "schema_version": "integer"})
    assert SPARK_TYPES == actual_types
