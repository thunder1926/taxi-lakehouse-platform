"""Run isolated Iceberg/dbt schema-evolution experiments in demo_* schemas."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

from pyhive import hive

PROJECT = Path('/tmp/phase5_schema_evolution_project')
DBT_SOURCE = Path('/dbt')
EVENT_FILE = '/workspace/data/raw/yellow_tripdata_2025-01_first10000.jsonl'
MODES = ('ignore', 'append_new_columns', 'sync_all_columns', 'fail')
BRONZE_COLUMNS = [
    'VendorID', 'tpep_pickup_datetime', 'tpep_dropoff_datetime', 'passenger_count', 'trip_distance',
    'RatecodeID', 'store_and_fwd_flag', 'PULocationID', 'DOLocationID', 'payment_type', 'fare_amount',
    'extra', 'mta_tax', 'tip_amount', 'tolls_amount', 'improvement_surcharge', 'total_amount',
    'congestion_surcharge', 'Airport_fee', 'event_id', 'event_time', 'schema_version', 'kafka_topic',
    'kafka_partition', 'kafka_offset', 'kafka_timestamp', 'ingested_at',
]
SILVER_BUSINESS_COLUMNS = [
    'event_id', 'vendor_id', 'pickup_datetime', 'dropoff_datetime', 'passenger_count', 'trip_distance',
    'rate_code', 'store_and_fwd_flag', 'pickup_location_id', 'dropoff_location_id', 'payment_type',
    'fare_amount', 'extra', 'mta_tax', 'tip_amount', 'tolls_amount', 'improvement_surcharge',
    'total_amount', 'congestion_surcharge', 'airport_fee', 'event_time', 'schema_version',
    'original_values_json', 'matched_pickup_location_id', 'matched_dropoff_location_id',
    'rule_violations', 'quality_flags',
]


def prepare_project() -> None:
    if PROJECT.exists():
        shutil.rmtree(PROJECT)
    shutil.copytree(DBT_SOURCE, PROJECT, ignore=shutil.ignore_patterns('target', 'logs', 'dbt_packages'))
    for name in ('silver_trips.sql', 'silver_trips_quarantine.sql'):
        path = PROJECT / 'models/silver' / name
        contents = path.read_text(encoding='utf-8')
        contents = contents.replace(
            "file_format='iceberg')",
            "file_format='iceberg', on_schema_change=var('on_schema_change_mode', 'ignore'))",
            1,
        )
        path.write_text(contents, encoding='utf-8')
    (PROJECT / 'models/staging/evolution_probe.sql').write_text(
        "{{ config(materialized='incremental', incremental_strategy='append', "
        "file_format='iceberg', on_schema_change=var('on_schema_change_mode', 'ignore')) }}\n"
        "select * from {{ source('bronze', 'taxi_trips_raw') }}\n"
        "{% if var('probe_filter', 'all') == 'old' %}where kafka_topic = 'taxi.trips.raw'\n"
        "{% elif var('probe_filter') == 'new' %}where kafka_topic = 'demo.schema.evolution'\n{% endif %}",
        encoding='utf-8',
    )


def vars_for(mode: str) -> dict:
    return {
        'demo_mode': True,
        'bronze_source_schema': 'demo_bronze',
        'demo_target_schemas': {
            'staging': f'demo_evo_{mode}_staging',
            'silver': f'demo_evo_{mode}_silver',
            'gold': 'demo_evo_gold',
            'default': 'demo_evo_default',
        },
        'on_schema_change_mode': mode,
        'probe_filter': 'old',
        'pickup_month_start': '2024-01-01 00:00:00',
        'pickup_month_end': '2026-01-01 00:00:00',
        'window_start': '2024-01-01',
        'window_end': '2025-01-31',
    }


def run_dbt(args: list[str], variables: dict) -> dict:
    command = ['dbt', *args, '--project-dir', str(PROJECT), '--profiles-dir', str(DBT_SOURCE), '--vars', json.dumps(variables)]
    completed = subprocess.run(command, cwd=str(PROJECT), text=True, capture_output=True)
    error_markers = ('Compilation Error', 'ERROR creating', 'AnalysisException:', 'HiveSQLException:', 'Error running query:')
    positions = [(completed.stdout.find(marker), marker) for marker in error_markers]
    positions = [(position, marker) for position, marker in positions if position >= 0]
    error_excerpt = None
    if positions:
        position, marker = min(positions)
        error_excerpt = {'marker': marker, 'text': completed.stdout[position:position + 1600]}
    return {'command': command, 'return_code': completed.returncode,
            'stdout_tail': completed.stdout[-6000:], 'stderr_tail': completed.stderr[-2000:],
            'error_excerpt': error_excerpt}


def columns(cursor, relation: str) -> list[str]:
    cursor.execute(f'describe {relation}')
    return [str(row[0]) for row in cursor.fetchall() if row and row[0] and not str(row[0]).startswith('#')]


def count(cursor, relation: str) -> int:
    cursor.execute(f'select count(1) from {relation}')
    return int(cursor.fetchone()[0])


def old_checksum(cursor, relation: str) -> dict:
    expressions = ', '.join(f'`{column}`' for column in SILVER_BUSINESS_COLUMNS)
    cursor.execute(
        f"select count(1), sum(cast(xxhash64({expressions}) as decimal(38,0))) from {relation} "
        "where kafka_topic = 'taxi.trips.raw'"
    )
    rows, checksum = cursor.fetchone()
    return {'row_count': int(rows), 'business_hash_sum': str(checksum or 0), 'columns': SILVER_BUSINESS_COLUMNS}


def main() -> None:
    conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
    cursor = conn.cursor()
    result = {'status': 'started', 'modes': {}, 'source': {}}
    try:
        cursor.execute('show namespaces in phase1')
        existing = [str(row[0]) for row in cursor.fetchall() if str(row[0]).startswith('demo_')]
        if existing:
            raise RuntimeError(f'refusing to overwrite existing demo namespaces: {existing}')
        cursor.execute('create namespace phase1.demo_bronze')
        cursor.execute("""create table phase1.demo_bronze.taxi_trips_raw using iceberg as
select old_rows.*, date_format(tpep_pickup_datetime, 'yyyy-MM-dd') as demo_partition_key from (
  select * from phase1.bronze.taxi_trips_raw
  where to_date(tpep_pickup_datetime) between date '2024-01-01' and date '2024-01-31'
  order by event_id limit 3000
) old_rows""")
        result['source']['initial_2024_rows'] = count(cursor, 'phase1.demo_bronze.taxi_trips_raw')
        result['source']['initial_columns'] = columns(cursor, 'phase1.demo_bronze.taxi_trips_raw')
        prepare_project()

        seed = run_dbt(['seed', '--select', 'taxi_zone_lookup'], vars_for('ignore'))
        result['demo_zone_seed'] = seed
        if seed['return_code'] != 0:
            result['status'] = 'failed'
            result['failed_step'] = 'demo zone seed'
            print(json.dumps(result, indent=2, sort_keys=True))
            return

        for mode in MODES:
            variables = vars_for(mode)
            result['modes'][mode] = {}
            initial = run_dbt(['run', '--select', 'stg_trips', 'trip_quality_rules', 'silver_trips', 'silver_trips_quarantine', 'evolution_probe'], variables)
            mode_result = result['modes'][mode]
            mode_result['initial_run'] = initial
            mode_result['initial_run_succeeded'] = initial['return_code'] == 0
            if initial['return_code'] == 0:
                silver_rel = f'phase1.demo_evo_{mode}_silver.silver_trips'
                quarantine_rel = f'phase1.demo_evo_{mode}_silver.silver_trips_quarantine'
                probe_rel = f'phase1.demo_evo_{mode}_staging.evolution_probe'
                mode_result['before'] = {
                    'silver_old_rows': old_checksum(cursor, silver_rel),
                    'quarantine_old_rows': old_checksum(cursor, quarantine_rel),
                    'probe_row_count': count(cursor, probe_rel),
                    'probe_columns': columns(cursor, probe_rel),
                }

        if not all(item.get('initial_run_succeeded') for item in result['modes'].values()):
            result['status'] = 'failed'
            result['failed_step'] = 'one or more initial mode runs'
            print(json.dumps(result, indent=2, sort_keys=True))
            return

        cursor.execute('alter table phase1.demo_bronze.taxi_trips_raw add column cbd_congestion_fee double')
        cursor.execute(f"create temporary view phase5_schema_json_probe using json options (path '{EVENT_FILE}')")
        result['source']['2025_json_rows'] = count(cursor, 'phase5_schema_json_probe')
        expressions = {
            'VendorID': 'cast(VendorID as int)',
            'tpep_pickup_datetime': 'cast(tpep_pickup_datetime as string)',
            'tpep_dropoff_datetime': 'cast(tpep_dropoff_datetime as string)',
            'passenger_count': 'cast(passenger_count as bigint)', 'trip_distance': 'cast(trip_distance as double)',
            'RatecodeID': 'cast(RatecodeID as bigint)', 'store_and_fwd_flag': 'cast(store_and_fwd_flag as string)',
            'PULocationID': 'cast(PULocationID as int)', 'DOLocationID': 'cast(DOLocationID as int)',
            'payment_type': 'cast(payment_type as bigint)', 'fare_amount': 'cast(fare_amount as double)',
            'extra': 'cast(extra as double)', 'mta_tax': 'cast(mta_tax as double)', 'tip_amount': 'cast(tip_amount as double)',
            'tolls_amount': 'cast(tolls_amount as double)', 'improvement_surcharge': 'cast(improvement_surcharge as double)',
            'total_amount': 'cast(total_amount as double)', 'congestion_surcharge': 'cast(congestion_surcharge as double)',
            'Airport_fee': 'cast(Airport_fee as double)', 'event_id': 'cast(event_id as string)',
            'event_time': 'cast(event_time as timestamp)', 'schema_version': 'cast(schema_version as int)',
            'kafka_topic': "cast('demo.schema.evolution' as string)", 'kafka_partition': 'cast(0 as int)',
            'kafka_offset': 'cast(row_number() over (order by event_id) as bigint)',
            'kafka_timestamp': 'current_timestamp()', 'ingested_at': 'current_timestamp()',
            'demo_partition_key': "date_format(cast(tpep_pickup_datetime as timestamp), 'yyyy-MM-dd')",
            'cbd_congestion_fee': 'cast(cbd_congestion_fee as double)',
        }
        selected = ', '.join(expressions[name] for name in BRONZE_COLUMNS + ['demo_partition_key', 'cbd_congestion_fee'])
        cursor.execute(
            f'insert into phase1.demo_bronze.taxi_trips_raw select {selected} '
            'from phase5_schema_json_probe order by event_id limit 3000'
        )
        result['source'].update({
            'altered_column': 'cbd_congestion_fee',
            '2025_rows_inserted': 3000,
            'bronze_rows_after_append': count(cursor, 'phase1.demo_bronze.taxi_trips_raw'),
            'columns_after_alter': columns(cursor, 'phase1.demo_bronze.taxi_trips_raw'),
        })

        for mode in MODES:
            variables = vars_for(mode)
            mode_result = result['modes'][mode]
            actual = run_dbt(['run', '--select', 'stg_trips', 'trip_quality_rules', 'silver_trips', 'silver_trips_quarantine'], variables)
            probe_variables = dict(variables, probe_filter='new')
            probe = run_dbt(['run', '--select', 'evolution_probe'], probe_variables)
            mode_result['after_stage_silver_quarantine'] = actual
            mode_result['after_stage_silver_quarantine_succeeded'] = actual['return_code'] == 0
            mode_result['after_probe'] = probe
            mode_result['probe_schema_change_succeeded'] = probe['return_code'] == 0
            silver_rel = f'phase1.demo_evo_{mode}_silver.silver_trips'
            quarantine_rel = f'phase1.demo_evo_{mode}_silver.silver_trips_quarantine'
            probe_rel = f'phase1.demo_evo_{mode}_staging.evolution_probe'
            try:
                silver_after = old_checksum(cursor, silver_rel)
                quarantine_after = old_checksum(cursor, quarantine_rel)
                probe_columns = columns(cursor, probe_rel)
                mode_result['after'] = {
                    'silver_old_rows': silver_after,
                    'quarantine_old_rows': quarantine_after,
                    'probe_row_count': count(cursor, probe_rel),
                    'probe_columns': probe_columns,
                }
                mode_result['silver_old_rows_checksum_unchanged'] = mode_result['before']['silver_old_rows'] == silver_after
                mode_result['quarantine_old_rows_checksum_unchanged'] = mode_result['before']['quarantine_old_rows'] == quarantine_after
                mode_result['actual_silver_has_cbd_column'] = 'cbd_congestion_fee' in columns(cursor, silver_rel)
                mode_result['probe_has_cbd_column'] = 'cbd_congestion_fee' in probe_columns
                if mode_result['probe_has_cbd_column']:
                    cursor.execute(
                        f"select sum(case when kafka_topic = 'taxi.trips.raw' and cbd_congestion_fee is null then 1 else 0 end), "
                        f"sum(case when kafka_topic = 'demo.schema.evolution' and cbd_congestion_fee is not null then 1 else 0 end) from {probe_rel}"
                    )
                    old_nulls, new_values = cursor.fetchone()
                    mode_result['probe_old_rows_new_field_nulls'] = int(old_nulls or 0)
                    mode_result['probe_2025_rows_new_field_nonnull'] = int(new_values or 0)
            except Exception as exc:
                mode_result['measurement_error'] = f'{type(exc).__name__}: {exc}'
        result['status'] = 'passed' if all(item.get('after_stage_silver_quarantine_succeeded') for item in result['modes'].values()) else 'partial'
        result['adapter_probe_fail_mode_return_code'] = result['modes']['fail']['after_probe']['return_code']
        print(json.dumps(result, indent=2, sort_keys=True))
    finally:
        cursor.close()
        conn.close()


if __name__ == '__main__':
    main()
