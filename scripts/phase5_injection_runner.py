from __future__ import annotations

import argparse
from datetime import date
import json
import math
import sys
from pathlib import Path
from typing import Any

from pyhive import hive

ROOT = Path('/workspace') if Path('/workspace').exists() else Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.phase5_injection import evaluate_case, load_expectations, summarize_matrix  # noqa: E402
from src.quality_gate import COUNT_METRICS, DRIFT_METRICS, RATE_METRICS  # noqa: E402

SOURCE_FIELDS = [
    'VendorID', 'tpep_pickup_datetime', 'tpep_dropoff_datetime', 'passenger_count',
    'trip_distance', 'RatecodeID', 'store_and_fwd_flag', 'PULocationID', 'DOLocationID',
    'payment_type', 'fare_amount', 'extra', 'mta_tax', 'tip_amount', 'tolls_amount',
    'improvement_surcharge', 'total_amount', 'congestion_surcharge', 'Airport_fee',
    'event_id', 'event_time', 'schema_version', 'kafka_timestamp', 'ingested_at',
]


def sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def scale_expression(column: str, scales: dict[str, float]) -> str:
    arms = ' '.join(
        f'when demo_partition_key = {sql_quote(key)} then cast({column} as double) * {value}'
        for key, value in scales.items()
    )
    return f'case {arms} else cast({column} as double) end'


def scaled_trip_distance_projection(scales: dict[str, float]) -> str:
    return scale_expression('trip_distance', scales) + ' as trip_distance'


def connect():
    return hive.Connection(host='spark-thrift', port=10000, username='spark')


def build_source(expectations: dict[str, Any], source_day: str = '2024-01-20') -> dict[str, Any]:
    source_day = date.fromisoformat(source_day).isoformat()
    conn = connect()
    cur = conn.cursor()
    try:
        cur.execute('show namespaces in phase1')
        namespaces = [str(row[0]) for row in cur.fetchall()]
        existing = [name for name in namespaces if name.startswith('demo_')]
        if existing:
            raise RuntimeError(f'demo namespaces already exist; stop for review: {existing}')
        cur.execute('create namespace phase1.demo_bronze')

        sample_ctes = []
        for index, case in enumerate(expectations['cases']):
            seed = int(case['seed'])
            case_id = sql_quote(case['case_id'])
            sample_ctes.append(
                f"sample_{index} as (select {case_id} as demo_partition_key, "
                f"row_number() over (order by xxhash64(event_id, {seed}), event_id) as sample_rn, "
                f"clean.* from clean where true)"
            )
        fields = ', '.join(SOURCE_FIELDS)
        ctes = ',\n'.join(sample_ctes)
        sample_union = '\nunion all\n'.join(
            f"select * from sample_{index} where sample_rn <= 20000"
            for index in range(len(expectations['cases']))
        )
        base_sql = f"""create table phase1.demo_bronze.injection_base using iceberg as
with ranked as (
  select {fields}, row_number() over(partition by event_id order by kafka_partition, kafka_offset) as dedup_rank
  from phase1.bronze.taxi_trips_raw
  where to_date(event_time) = date '{source_day}' and event_id is not null
), clean as (select {fields} from ranked where dedup_rank = 1),
{ctes}
{sample_union}
"""
        cur.execute(base_sql)

        fractional = {}
        for case in expectations['cases']:
            if case['severity']['kind'] == 'fraction_of_rows':
                fraction = math.ceil(20000 * int(case['severity']['percent']) / 100)
                fractional[case['case_id']] = fraction

        def case_condition(case_id: str, row_limit: int | None = None) -> str:
            condition = f'demo_partition_key = {sql_quote(case_id)}'
            if row_limit is not None:
                condition += f' and sample_rn <= {row_limit}'
            return condition

        def corruption(column: str, affected: dict[str, str], else_expr: str | None = None) -> str:
            parts = []
            for case_id, expression in affected.items():
                parts.append(f'when {case_condition(case_id, fractional.get(case_id))} then {expression}')
            fallback = else_expr or column
            return 'case ' + ' '.join(parts) + f' else {fallback} end'

        null_passenger = {c: 'cast(null as bigint)' for c in fractional if c.startswith('null_passenger_count_')}
        negative_fare = {c: '-abs(cast(fare_amount as double))' for c in fractional if c.startswith('negative_fare_amount_')}
        swap_pickup = {c: 'tpep_dropoff_datetime' for c in fractional if c.startswith('dropoff_before_pickup_')}
        swap_dropoff = {c: 'tpep_pickup_datetime' for c in fractional if c.startswith('dropoff_before_pickup_')}
        invalid_loc = {c: 'cast(999 as int)' for c in fractional if c.startswith('invalid_location_id_')}
        shifted_pickup = {c: 'cast(tpep_pickup_datetime as timestamp) + interval 60 days' for c in fractional if c.startswith('pickup_shifted_out_of_month_')}
        null_pickup = {c: 'cast(null as timestamp)' for c in fractional if c.startswith('null_pickup_datetime_')}
        null_payment = {c: 'cast(null as bigint)' for c in fractional if c.startswith('null_payment_type_')}

        fare_scales = {c['case_id']: float(c['severity']['factor']) for c in expectations['cases'] if c['scenario'] == 'fare_scale'}
        distance_scales = {c['case_id']: float(c['severity']['factor']) for c in expectations['cases'] if c['scenario'] == 'distance_scale'}
        tip_scales = {c['case_id']: float(c['severity']['factor']) for c in expectations['cases'] if c['scenario'] == 'tip_scale'}

        loss_arms = []
        for case in expectations['cases']:
            if case['scenario'] == 'row_loss':
                keep = int(case['severity']['percent'])
                count = math.ceil(20000 * keep / 100)
                loss_arms.append(f"(demo_partition_key = {sql_quote(case['case_id'])} and sample_rn <= {count})")
        projection = [
            "concat(demo_partition_key, '::', event_id) as event_id",
            'VendorID',
            corruption('tpep_pickup_datetime', {**swap_pickup, **shifted_pickup, **null_pickup}),
            corruption('tpep_dropoff_datetime', swap_dropoff),
            corruption('passenger_count', null_passenger),
            scaled_trip_distance_projection(distance_scales),
            'RatecodeID', 'store_and_fwd_flag',
            corruption('PULocationID', invalid_loc),
            'DOLocationID',
            corruption('payment_type', null_payment),
            corruption('fare_amount', negative_fare, scale_expression('fare_amount', fare_scales)),
            'extra', 'mta_tax',
            scale_expression('tip_amount', tip_scales) + ' as tip_amount',
            'tolls_amount', 'improvement_surcharge', 'total_amount', 'congestion_surcharge', 'Airport_fee',
            'cast(event_time as timestamp) as event_time', 'schema_version',
            "cast('demo.synthetic' as string) as kafka_topic", 'cast(0 as int) as kafka_partition',
            'cast(sample_rn as bigint) as kafka_offset', 'kafka_timestamp', 'ingested_at',
            'demo_partition_key',
        ]
        # Every SQL expression except scale_expr above has its output alias here.
        projection[2] += ' as tpep_pickup_datetime'
        projection[3] += ' as tpep_dropoff_datetime'
        projection[4] += ' as passenger_count'
        projection[8] += ' as PULocationID'
        projection[10] += ' as payment_type'
        projection[11] += ' as fare_amount'
        main_projection = ',\n  '.join(projection)
        where = "demo_partition_key <> 'empty_partition'"
        if loss_arms:
            where += ' and (' + ' or '.join(loss_arms) + ' or demo_partition_key not in (' + ','.join(sql_quote(c['case_id']) for c in expectations['cases'] if c['scenario'] == 'row_loss') + '))'
        dup_projection = list(projection)
        dup_projection[0] = "concat(demo_partition_key, '::', event_id) as event_id"
        dup_projection[24] = 'cast(sample_rn + 20000 as bigint) as kafka_offset'
        duplication = f"select {', '.join(dup_projection)} from phase1.demo_bronze.injection_base where demo_partition_key = 'row_duplication_2x'"
        raw_sql = f"""create table phase1.demo_bronze.taxi_trips_raw using iceberg as
select {main_projection}
from phase1.demo_bronze.injection_base
where {where}
union all
{duplication}
"""
        cur.execute(raw_sql)
        cur.execute('select demo_partition_key, count(1), count(distinct event_id) from phase1.demo_bronze.taxi_trips_raw group by demo_partition_key order by demo_partition_key')
        case_counts = [{'case_id': r[0], 'rows': int(r[1]), 'distinct_event_ids': int(r[2])} for r in cur.fetchall()]
        cur.execute('select count(1) from phase1.demo_bronze.injection_base')
        base_count = int(cur.fetchone()[0])
        cur.execute('select count(1) from phase1.demo_bronze.taxi_trips_raw')
        raw_count = int(cur.fetchone()[0])
        return {'status': 'passed', 'sample_size_per_case': 20000, 'seed_count': len(expectations['cases']), 'base_sample_rows': base_count, 'synthetic_bronze_rows': raw_count, 'case_counts': case_counts, 'namespaces_created': ['demo_bronze']}
    finally:
        cur.close(); conn.close()


def read_metrics() -> dict[str, Any]:
    conn = connect(); cur = conn.cursor()
    columns = ['partition_key', *COUNT_METRICS, *RATE_METRICS, *DRIFT_METRICS]
    cur.execute('select ' + ', '.join(columns) + ' from phase1.demo_staging.dq_partition_metrics order by partition_key')
    rows = []
    for raw in cur.fetchall():
        item = dict(zip(columns, raw))
        for metric in COUNT_METRICS:
            if item.get(metric) is not None:
                item[metric] = int(item[metric])
        for metric in (*RATE_METRICS, *DRIFT_METRICS):
            if item.get(metric) is not None:
                item[metric] = float(item[metric])
        rows.append(item)
    extra_cols = ['demo_partition_key', 'sum(tip_amount) / nullif(sum(fare_amount),0) as aggregate_tip_rate']
    cur.execute('select ' + ', '.join(extra_cols) + ' from phase1.demo_silver.silver_trips group by demo_partition_key')
    aggregates = {row[0]: (float(row[1]) if row[1] is not None else None) for row in cur.fetchall()}
    cur.close(); conn.close()
    for row in rows:
        bronze = row.get('bronze_distinct_event_ids') or 0
        for rule in ('null_pickup_datetime','null_dropoff_datetime','dropoff_before_pickup','trip_duration_over_24h','pickup_outside_january_2024','negative_trip_distance','absurd_trip_distance','null_or_missing_pickup_location','null_or_missing_dropoff_location'):
            count_name = 'violation_count_' + rule
            row['violation_rate_' + rule] = float(row.get(count_name) or 0) / bronze if bronze else 0.0
        row['aggregate_tip_rate'] = aggregates.get(row['partition_key'])
    return {'status': 'passed', 'metrics_rows': rows, 'metric_row_count': len(rows)}


def gate_matrix(metrics_doc: dict[str, Any], expectations: dict[str, Any], thresholds: dict[str, Any]) -> dict[str, Any]:
    by_key = {row['partition_key']: row for row in metrics_doc['metrics_rows']}
    outcomes = {}
    cases = []
    for case in expectations['cases']:
        key = case['case_id']
        metrics = by_key.get(key)
        observed_count = int(metrics.get('bronze_distinct_event_ids') or 0) if metrics else 0
        result = evaluate_case(metrics, key, 20000, thresholds)
        outcomes[key] = result
        cases.append({'case_id': key, 'scenario': case['scenario'], 'severity': case['severity'], 'seed': case['seed'], 'sample_size': case['sample_size'], 'should_block': case['should_block'], 'decision': result['status'], 'matches_expectation': (result['status'] == 'blocked') == case['should_block'], 'metrics': metrics, 'breaches': result['reasons']})
    summary = summarize_matrix(expectations['cases'], outcomes)
    return {'cases': cases, 'summary': summary, 'expectations_unchanged': expectations['status'] == 'preregistered', 'matrix_case_count': len(cases)}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['build-source','read-metrics','evaluate','count-demo','drop-demo'])
    parser.add_argument('--output', default=None)
    parser.add_argument('--thresholds', default=str(ROOT / 'dbt/dq_thresholds.yml'))
    parser.add_argument('--metrics', default=str(ROOT / 'results/phase5_injection_metrics.json'))
    parser.add_argument('--expectations', default=str(ROOT / 'results/phase5_injection_expectations.json'))
    parser.add_argument('--source-day', default='2024-01-20')
    args = parser.parse_args()
    expectations = load_expectations(args.expectations)
    if args.action == 'build-source':
        result = build_source(expectations, args.source_day)
    elif args.action == 'read-metrics':
        result = read_metrics()
    elif args.action == 'evaluate':
        import yaml
        metrics_doc = json.loads(Path(args.metrics).read_text(encoding='utf-8'))
        thresholds = yaml.safe_load(Path(args.thresholds).read_text(encoding='utf-8'))
        result = gate_matrix(metrics_doc, expectations, thresholds)
        result['status'] = 'passed'
    elif args.action in ('count-demo', 'drop-demo'):
        conn = connect(); cur = conn.cursor()
        cur.execute('show namespaces in phase1')
        namespaces = [str(row[0]) for row in cur.fetchall()]
        demo = sorted(name for name in namespaces if name.startswith('demo_'))
        counts = []
        for namespace in demo:
            cur.execute(f'show tables in phase1.{namespace}')
            tables = [str(row[1]) for row in cur.fetchall()]
            for table in tables:
                cur.execute(f'select count(1) from phase1.{namespace}.{table}')
                counts.append({'namespace': namespace, 'table': table, 'rows_before_drop': int(cur.fetchone()[0])})
        if args.action == 'drop-demo':
            for namespace in demo:
                cur.execute(f'show tables in phase1.{namespace}')
                tables = [str(row[1]) for row in cur.fetchall()]
                for table in tables:
                    cur.execute(f'drop table phase1.{namespace}.{table}')
                cur.execute(f'drop schema phase1.{namespace}')
        cur.execute('show namespaces in phase1')
        remaining = sorted(str(row[0]) for row in cur.fetchall() if str(row[0]).startswith('demo_'))
        cur.close(); conn.close()
        result = {
            'status': 'passed' if (args.action == 'count-demo' or not remaining) else 'failed',
            'demo_namespace_row_counts_before_drop': counts,
            'dropped_namespaces': demo if args.action == 'drop-demo' else [],
            'remaining_demo_namespaces': remaining,
            'action': args.action,
        }
    else:
        raise AssertionError(f'unhandled action {args.action}')
    rendered = json.dumps(result, default=str, indent=2, sort_keys=True)
    if args.output:
        Path(args.output).write_text(rendered, encoding='utf-8')
    print(rendered)
    return 0 if result.get('status') == 'passed' else 2


if __name__ == '__main__':
    raise SystemExit(main())
