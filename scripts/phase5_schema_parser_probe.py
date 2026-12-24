"""Exercise bronze_stream._write_batch parsing without Kafka or table writes."""

from __future__ import annotations

import json
import sys
from functools import reduce
from operator import or_
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, '/workspace/src')
from spark import bronze_stream  # noqa: E402


INPUT = Path('/workspace/data/raw/yellow_tripdata_2025-01_first10000.jsonl')


def events_from_file():
    with INPUT.open(encoding='utf-8') as source:
        return [json.loads(line) for line in source]


def build_batch(spark, events, start_offset):
    schema = StructType([
        StructField('topic', StringType(), False),
        StructField('partition', IntegerType(), False),
        StructField('offset', LongType(), False),
        StructField('timestamp', TimestampType(), True),
        StructField('value', BinaryType(), False),
    ])
    rows = [
        ('schema-probe-no-topic', 0, start_offset + i, None,
         json.dumps(event, separators=(',', ':'), ensure_ascii=False).encode('utf-8'))
        for i, event in enumerate(events)
    ]
    return spark.createDataFrame(rows, schema)


def main():
    events = events_from_file()
    spark = (SparkSession.builder.master('local[2]').appName('phase5-schema-parser-probe')
             .config('spark.ui.enabled', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    captured = {}

    def capture_without_write(rows, table, batch_id, kind):
        count = rows.count()
        entry = {'row_count': count, 'would_target': table, 'batch_id': batch_id}
        if kind == 'bronze':
            fields = [field.name for field in bronze_stream.spark_schema().fields]
            null_condition = reduce(or_, [F.col(name).isNull() for name in fields])
            entry['rows_with_any_contract_null'] = rows.where(null_condition).count()
            entry['null_counts_by_contract_field'] = {
                name: rows.where(F.col(name).isNull()).count() for name in fields
            }
            entry['output_columns'] = rows.columns
            entry['unknown_cbd_field_present_in_bronze_projection'] = 'cbd_congestion_fee' in rows.columns
        else:
            grouped = rows.groupBy('reject_reason').count().collect()
            entry['reject_reasons'] = {row['reject_reason']: row['count'] for row in grouped}
            entry['raw_payload_has_parser_extra_field'] = bool(
                rows.where(F.instr('raw_payload', 'parser_extra_field') > 0).limit(1).count()
            )
            entry['raw_payload_has_cbd_congestion_fee'] = bool(
                rows.where(F.instr('raw_payload', 'cbd_congestion_fee') > 0).limit(1).count()
            )
        captured[f'batch_{batch_id}_{kind}'] = entry

    bronze_stream._merge_by_kafka_coordinates = capture_without_write
    try:
        bronze_stream._write_batch(build_batch(spark, events, 0), 0)
        modified = []
        for event in events:
            row = dict(event)
            row['parser_extra_field'] = 'fixture-extra-value'
            row.pop('event_id', None)
            modified.append(row)
        bronze_stream._write_batch(build_batch(spark, modified, len(events)), 1)
        print(json.dumps({
            'status': 'passed',
            'parser_function': 'src/spark/bronze_stream.py::_write_batch',
            'mode': 'local Spark DataFrames; _merge_by_kafka_coordinates replaced with a collector, no Kafka topic or table writes',
            'input_events': len(events),
            'base_2025_events': {
                'bronze': captured.get('batch_0_bronze'),
                'rejects': captured.get('batch_0_rejects'),
            },
            'extra_field_plus_missing_event_id': {
                'bronze': captured.get('batch_1_bronze'),
                'rejects': captured.get('batch_1_rejects'),
            },
            'extra_field_is_in_parser_schema': 'cbd_congestion_fee' in bronze_stream.spark_schema().fieldNames(),
        }, indent=2, sort_keys=True))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
