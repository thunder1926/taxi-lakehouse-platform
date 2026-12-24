from __future__ import annotations

import argparse
import json
import subprocess
import sys

VARS = {
    'demo_mode': True,
    'bronze_source_schema': 'demo_bronze',
    'demo_target_schemas': {
        'staging': 'demo_staging',
        'silver': 'demo_silver',
        'gold': 'demo_gold',
        'default': 'demo_default',
    },
    'pickup_month_start': '2024-01-01 00:00:00',
    'pickup_month_end': '2024-02-01 00:00:00',
}


def command(action: str) -> list[str]:
    verb = 'parse' if action == 'parse' else 'run'
    base = ['dbt', verb, '--project-dir', '/dbt', '--profiles-dir', '/dbt']
    if action == 'parse':
        return base + ['--no-partial-parse', '--vars', json.dumps(VARS)]
    if action == 'stage':
        return base + ['--select', 'stg_trips', 'trip_quality_rules', 'silver_trips', 'silver_trips_quarantine', 'dq_partition_metrics', '--vars', json.dumps(VARS)]
    if action == 'dimensions':
        return base + ['--select', 'dim_date', 'dim_payment_type', 'dim_rate_code', 'dim_zone', '--vars', json.dumps(VARS)]
    raise ValueError(action)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['parse', 'run', 'seed', 'stage', 'dimensions'])
    args = parser.parse_args()
    if args.action == 'seed':
        argv = ['dbt', 'seed', '--project-dir', '/dbt', '--profiles-dir', '/dbt', '--select', 'taxi_zone_lookup', 'payment_type', 'rate_code', '--vars', json.dumps(VARS)]
    elif args.action == 'run':
        argv = ['dbt', 'run', '--project-dir', '/dbt', '--profiles-dir', '/dbt', '--vars', json.dumps(VARS)]
    else:
        argv = command(args.action)
    print(json.dumps({'argv': argv}), flush=True)
    completed = subprocess.run(argv, cwd='/workspace')
    return completed.returncode


if __name__ == '__main__':
    raise SystemExit(main())
