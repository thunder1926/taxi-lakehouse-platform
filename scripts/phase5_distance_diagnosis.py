from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml
from pyhive import hive

ROOT = Path('/workspace')
sys.path.insert(0, str(ROOT))
from scripts.phase5_injection import evaluate_case  # noqa: E402

CASES = ('distance_scale_x10', 'fare_scale_x10')


def query(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchall()


def main():
    conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
    cur = conn.cursor()
    result = {'status': 'passed', 'sql_results': {}, 'cases': {}}
    try:
        sqls = {
            'base_means': "select demo_partition_key, count(1), avg(trip_distance) from phase1.demo_bronze.injection_base where demo_partition_key in ('distance_scale_x10','fare_scale_x10') group by demo_partition_key order by demo_partition_key",
            'injected_bronze_means': "select demo_partition_key, count(1), avg(trip_distance) from phase1.demo_bronze.taxi_trips_raw where demo_partition_key in ('distance_scale_x10','fare_scale_x10') group by demo_partition_key order by demo_partition_key",
            'silver_means': "select demo_partition_key, count(1), avg(trip_distance) from phase1.demo_silver.silver_trips where demo_partition_key in ('distance_scale_x10','fare_scale_x10') group by demo_partition_key order by demo_partition_key",
            'quarantine_counts': "select k.demo_partition_key, count(q.event_id) from (select 'distance_scale_x10' as demo_partition_key union all select 'fare_scale_x10') k left join phase1.demo_silver.silver_trips_quarantine q on q.demo_partition_key=k.demo_partition_key group by k.demo_partition_key order by k.demo_partition_key",
            'rule_violations': "select demo_partition_key, rule, count(1) as rows from phase1.demo_staging.stg_trips lateral view explode(rule_violations) e as rule where demo_partition_key in ('distance_scale_x10','fare_scale_x10') group by demo_partition_key, rule order by demo_partition_key, rule",
        }
        for name, sql in sqls.items():
            result['sql_results'][name] = {'sql': sql, 'rows': query(cur, sql)}
        for case in CASES:
            row = query(cur, f"select * from phase1.demo_staging.dq_partition_metrics where partition_key='{case}'")
            cur.execute('describe phase1.demo_staging.dq_partition_metrics')
            cols = [str(r[0]) for r in cur.fetchall()]
            if not row:
                raise RuntimeError(f'missing metric row for {case}')
            metrics = dict(zip(cols, row[0]))
            aggregates = query(cur, f"select sum(tip_amount)/nullif(sum(fare_amount),0) from phase1.demo_silver.silver_trips where demo_partition_key='{case}'")
            metrics['aggregate_tip_rate'] = float(aggregates[0][0]) if aggregates and aggregates[0][0] is not None else None
            bronze = int(metrics.get('bronze_distinct_event_ids') or 0)
            for rule in ('null_pickup_datetime','null_dropoff_datetime','dropoff_before_pickup','trip_duration_over_24h','pickup_outside_january_2024','negative_trip_distance','absurd_trip_distance','null_or_missing_pickup_location','null_or_missing_dropoff_location'):
                count_name = 'violation_count_' + rule
                metrics['violation_rate_' + rule] = float(metrics.get(count_name) or 0) / bronze if bronze else 0.0
            result['cases'][case] = {'metrics': metrics, 'evaluations': {}}
            for version, path in [('v1', ROOT/'dbt/dq_thresholds.yml'), ('v2', ROOT/'dbt/dq_thresholds_v2_proposed.yml')]:
                thresholds = yaml.safe_load(path.read_text(encoding='utf-8'))
                metric_thresholds = {}
                for section_name in ('rates', 'drift', 'extra_rates', 'extra_drift'):
                    for metric, spec in thresholds.get(section_name, {}).items():
                        if not isinstance(spec, dict):
                            continue
                        if section_name.endswith('rates') and 'threshold' in spec:
                            metric_thresholds[metric] = spec['threshold']
                        elif section_name.endswith('drift') and 'median' in spec:
                            metric_thresholds[metric] = {'median': spec['median'], 'allowed_relative_deviation': spec['allowed_relative_deviation']}
                metric_thresholds.update({
                    'bronze_distinct_event_ids': {'exact': 20000},
                    'silver_plus_quarantine_rows': {'must_equal': 'bronze_distinct_event_ids'},
                })
                result['cases'][case].setdefault('thresholds_by_metric', {})[version] = {
                    metric: metric_thresholds.get(metric, 'no threshold configured') for metric in metrics
                }
                decision = evaluate_case(metrics, case, 20000, thresholds)
                checks = {}
                for metric, spec in thresholds['rates'].items():
                    if not isinstance(spec, dict) or 'threshold' not in spec:
                        continue
                    obs = metrics.get(metric)
                    checks[metric] = {'evaluated': True, 'observed': obs, 'threshold': spec['threshold'], 'breached': obs is None or float(obs) > float(spec['threshold'])}
                for metric, spec in thresholds['drift'].items():
                    if not isinstance(spec, dict) or 'median' not in spec:
                        continue
                    obs = metrics.get(metric)
                    allowed = spec['allowed_relative_deviation']
                    rel = None if obs is None else abs(float(obs)-float(spec['median']))/max(abs(float(spec['median'])), float(thresholds['drift']['relative_denominator_floor']))
                    checks[metric] = {'evaluated': True, 'observed': obs, 'threshold': {'median': spec['median'], 'allowed_relative_deviation': allowed}, 'relative_deviation': rel, 'breached': rel is None or rel > allowed}
                for metric, spec in thresholds.get('extra_rates', {}).items():
                    obs=metrics.get(metric); checks[metric]={'evaluated': True, 'observed': obs, 'threshold': spec['threshold'], 'breached': obs is None or float(obs)>float(spec['threshold'])}
                for metric, spec in thresholds.get('extra_drift', {}).items():
                    obs=metrics.get(metric); rel=None if obs is None else abs(float(obs)-float(spec['median']))/max(abs(float(spec['median'])), float(thresholds['drift']['relative_denominator_floor']))
                    checks[metric]={'evaluated': True, 'observed': obs, 'threshold': {'median': spec['median'], 'allowed_relative_deviation': spec['allowed_relative_deviation']}, 'relative_deviation': rel, 'breached': rel is None or rel>float(spec['allowed_relative_deviation'])}
                result['cases'][case]['evaluations'][version] = {'decision': decision, 'per_metric': checks}
    finally:
        cur.close(); conn.close()
    print(json.dumps(result, default=str, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
