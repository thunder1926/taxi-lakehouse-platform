from datetime import datetime
from decimal import Decimal

from producer.events import event_id, row_to_event


def test_event_id_is_deterministic_by_source_name_and_row():
    assert event_id("source.parquet", 17) == event_id("/other/path/source.parquet", 17)
    assert event_id("source.parquet", 17) != event_id("source.parquet", 18)
    assert len(event_id("source.parquet", 17)) == 64


def test_mapping_preserves_null_timestamp_decimal_and_source_columns():
    timestamp = datetime(2024, 1, 2, 3, 4, 5, 123456)
    row = {"VendorID": 2, "nullable": None, "tpep_pickup_datetime": timestamp,
           "fare_amount": Decimal("-1.2500")}
    event = row_to_event(row, "fixture.parquet", 0)
    assert event["VendorID"] == 2
    assert event["nullable"] is None
    assert event["tpep_pickup_datetime"] == "2024-01-02T03:04:05.123456"
    assert event["event_time"] == "2024-01-02T03:04:05.123456"
    assert event["fare_amount"] == "-1.2500"
    assert event["schema_version"] == 1
    assert set(row).issubset(event)

