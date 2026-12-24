from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, "/workspace")

from dagster import Field, MetadataValue, Output, job, op
from pyhive import hive
import yaml

from scripts.phase5_injection import evaluate_case
from src.quality_gate import COUNT_METRICS, DRIFT_METRICS, RATE_METRICS

ROOT = Path('/workspace')
DBT = Path('/dbt')
THRESHOLDS = yaml.safe_load((DBT / 'dq_thresholds.yml').read_text(encoding='utf-8'))
COLUMNS = ['partition_key', *COUNT_METRICS, *RATE_METRICS, *DRIFT_METRICS]


def metric_for(case_id: str) -> dict[str, Any] | None:
    conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
    cur = conn.cursor()
    cur.execute('select ' + ', '.join(COLUMNS) + " from phase1.demo_staging.dq_partition_metrics where partition_key = '" + case_id + "'")
    row = cur.fetchone()
    cur.close(); conn.close()
    if row is None:
        return None
    values = dict(zip(COLUMNS, row))
    for metric in COUNT_METRICS:
        if values.get(metric) is not None:
            values[metric] = int(values[metric])
    for metric in (*RATE_METRICS, *DRIFT_METRICS):
        if values.get(metric) is not None:
            values[metric] = float(values[metric])
    return values


def count_fact(case_id: str | None = None) -> int:
    conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
    cur = conn.cursor()
    try:
        cur.execute('select count(1) from phase1.demo_gold.fact_trips')
        total = int(cur.fetchone()[0])
    except Exception as exc:
        if 'TABLE_OR_VIEW_NOT_FOUND' in str(exc):
            total = 0
        else:
            cur.close(); conn.close(); raise
    cur.close(); conn.close()
    return total


def count_fact_for_case(case_id: str) -> int:
    conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
    cur = conn.cursor()
    try:
        cur.execute("select count(1) from phase1.demo_gold.fact_trips where substring(event_id, 1, length('" + case_id + "::')) = '" + case_id + "::'")
        count = int(cur.fetchone()[0])
    except Exception as exc:
        if 'TABLE_OR_VIEW_NOT_FOUND' in str(exc):
            count = 0
        else:
            cur.close(); conn.close(); raise
    cur.close(); conn.close()
    return count


@op(config_schema={
    'case_id': str,
    'override': Field(bool, default_value=False),
    'override_reason': Field(str, is_required=False),
})
def demo_quality_gate(context):
    config = context.op_config
    case_id = config['case_id']
    if config['override'] and not (config.get('override_reason') or '').strip():
        raise ValueError('override=true requires a non-empty override_reason')
    decision = evaluate_case(
        metric_for(case_id), case_id, 20000, THRESHOLDS,
        override=config['override'], override_reason=config.get('override_reason'),
    )
    tags = {'quality_gate': decision['status'], 'quality_gate_reasons': json.dumps(decision['reasons'], sort_keys=True)}
    if decision['override_reason']:
        tags['quality_gate_override_reason'] = decision['override_reason']
    context.instance.add_run_tags(context.run_id, tags)
    decision['run_tags'] = tags
    return Output(decision, metadata={
        'quality_gate': MetadataValue.text(decision['status']),
        'reasons': MetadataValue.json(decision['reasons']),
        'override_reason': MetadataValue.text(decision['override_reason'] or ''),
    })


@op
def demo_gold_fact(context, gate_result: dict[str, Any]):
    case_id = gate_result['partition_key']
    before = count_fact(case_id)
    if gate_result['status'] == 'blocked':
        case_rows_before = count_fact_for_case(case_id)
        after = count_fact()
        case_rows_after = count_fact_for_case(case_id)
        result = {'updated': False, 'case_id': case_id, 'before_rows': before, 'after_rows': after, 'case_fact_rows_before': case_rows_before, 'case_fact_rows_after': case_rows_after, 'run_tags': gate_result['run_tags']}
        return Output(result, metadata={
            'gold_updated': MetadataValue.bool(False),
            'quality_gate': MetadataValue.text('blocked'),
            'reasons': MetadataValue.json(gate_result['reasons']),
        })
    dbt_vars = {
        'demo_mode': True,
        'demo_partition_key': case_id,
        'bronze_source_schema': 'demo_bronze',
        'demo_target_schemas': {'staging': 'demo_staging', 'silver': 'demo_silver', 'gold': 'demo_gold', 'default': 'demo_default'},
        'pickup_month_start': '2024-01-01 00:00:00',
        'pickup_month_end': '2024-02-01 00:00:00',
    }
    command = [
        'dbt', 'run', '--project-dir', str(DBT), '--profiles-dir', str(DBT),
        '--select', 'fact_trips', '--vars', json.dumps(dbt_vars),
    ]
    completed = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=600)
    if completed.returncode != 0:
        raise RuntimeError(f"demo fact dbt failed ({completed.returncode}): {completed.stderr[-3000:]}\n{completed.stdout[-3000:]}")
    after = count_fact(case_id)
    conn = hive.Connection(host='spark-thrift', port=10000, username='spark')
    cur = conn.cursor()
    case_rows = count_fact_for_case(case_id)
    result = {
        'updated': after > before,
        'case_id': case_id,
        'before_rows': before,
        'after_rows': after,
        'case_fact_rows': case_rows,
        'quality_gate': gate_result['status'],
        'override_reason': gate_result['override_reason'],
        'run_tags': gate_result['run_tags'],
    }
    return Output(result, metadata={
        'gold_updated': MetadataValue.bool(result['updated']),
        'quality_gate': MetadataValue.text(gate_result['status']),
        'override_reason': MetadataValue.text(gate_result['override_reason'] or ''),
        'case_fact_rows': MetadataValue.int(case_rows),
    })


@job
def phase5_demo_quality_job():
    demo_gold_fact(demo_quality_gate())


def run_case(case_id: str, override: bool = False, override_reason: str | None = None) -> dict[str, Any]:
    config = {'ops': {'demo_quality_gate': {'config': {'case_id': case_id, 'override': override}}}}
    if override_reason is not None:
        config['ops']['demo_quality_gate']['config']['override_reason'] = override_reason
    result = phase5_demo_quality_job.execute_in_process(run_config=config)
    gate = result.output_for_node('demo_quality_gate')
    gold = result.output_for_node('demo_gold_fact')
    events = []
    for event in result.all_events:
        if event.event_type_value == 'STEP_OUTPUT':
            data = event.event_specific_data
            metadata = getattr(data, 'metadata', {})
            events.append({'step_key': event.step_key, 'output_name': getattr(data, 'output_name', None), 'metadata': str(metadata)})
    return {'run_id': result.run_id, 'success': result.success, 'case_id': case_id, 'gate': gate, 'gold': gold, 'step_output_metadata': events}


def main() -> None:
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--pass-case', required=True)
    parser.add_argument('--blocked-case', required=True)
    parser.add_argument('--override-reason', default='approved isolated Phase 5 demo override')
    parser.add_argument('--output', default='/tmp/phase5_injection_dagster_runs.json')
    args = parser.parse_args()
    results = []
    results.append(run_case(args.pass_case))
    results.append(run_case(args.blocked_case))
    results.append(run_case(args.blocked_case, override=True, override_reason=args.override_reason))
    validations = {
        'pass_case': results[0]['success'] and results[0]['gate']['status'] == 'passed' and results[0]['gold']['updated'],
        'blocked_case': results[1]['success'] and results[1]['gate']['status'] == 'blocked' and not results[1]['gold']['updated'] and results[1]['gold']['before_rows'] == results[1]['gold']['after_rows'] and results[1]['gold']['case_fact_rows_before'] == 0 and results[1]['gold']['case_fact_rows_after'] == 0,
        'override_case': results[2]['success'] and results[2]['gate']['status'] == 'overridden' and results[2]['gate']['override_reason'] == args.override_reason and results[2]['gold']['updated'] and results[2]['gold']['case_fact_rows'] > 0,
    }
    document = {'status': 'passed' if all(validations.values()) else 'failed', 'validations': validations, 'runs': results}
    Path(args.output).write_text(json.dumps(document, default=str, indent=2), encoding='utf-8')
    print(json.dumps(document, default=str, indent=2))


if __name__ == '__main__':
    main()
