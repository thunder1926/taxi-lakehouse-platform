from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from statistics import median
from typing import Any, Mapping

HARD_RULE_METRICS = {
    'violation_rate_dropoff_before_pickup',
    'violation_rate_null_or_missing_pickup_location',
    'violation_rate_pickup_outside_january_2024',
    'violation_rate_null_pickup_datetime',
}


def propose_v2(defaults: Mapping[str, Any], metrics: list[Mapping[str, Any]]) -> dict[str, Any]:
    controls = [row for row in metrics if str(row.get('partition_key', '')).startswith('clean_control_seed_')]
    if len(controls) != 3:
        raise ValueError(f'expected 3 clean controls for v2 proposal, got {len(controls)}')
    result = deepcopy(defaults)
    for metric, spec in result['rates'].items():
        if not isinstance(spec, Mapping) or 'threshold' not in spec:
            continue
        threshold = max(float(spec['threshold']) * 0.5, 0.0005)
        spec['threshold'] = threshold
        spec['rule'] = 'proposed max(0.5 × the v1 threshold, 0.0005 floor); tightened after review of v1 misses and borderline rates.'
    result['extra_rates'] = {
        metric: {'threshold': 0.03, 'rule': '3% per-hard-rule violation share; proposal selected after v1 matrix review.'}
        for metric in sorted(HARD_RULE_METRICS)
    }
    for metric in ('mean_fare_amount', 'mean_trip_distance', 'mean_tip_pct', 'mean_duration_minutes'):
        center = float(median(float(row[metric]) for row in controls if row.get(metric) is not None))
        result['drift'][metric]['median'] = center
        result['drift'][metric]['allowed_relative_deviation'] = 0.25
        result['drift'][metric]['rule'] = '25% relative deviation from median of the three clean demo controls; post-v1 sample reference.'
    tip_center = float(median(float(row['aggregate_tip_rate']) for row in controls if row.get('aggregate_tip_rate') is not None))
    result['extra_drift'] = {
        'aggregate_tip_rate': {
            'median': tip_center,
            'allowed_relative_deviation': 0.25,
            'rule': 'Aggregate sum(tip_amount)/sum(fare_amount), ±25% from median of three clean demo controls; added after v1 review.'
        }
    }
    result['version'] = 2
    result['proposal_observations'] = {}
    for metric, spec in result['rates'].items():
        if not isinstance(spec, Mapping) or 'threshold' not in spec:
            continue
        result['proposal_observations'][metric] = {
            'v1_observed_max': defaults['rates'][metric].get('observed_max'),
            'v1_threshold': defaults['rates'][metric]['threshold'],
            'proposed_threshold': result['rates'][metric]['threshold'],
            'rationale': result['rates'][metric]['rule'],
        }
    for metric in sorted(HARD_RULE_METRICS):
        result['proposal_observations'][metric] = {
            'clean_control_max': max(float(row.get(metric, 0) or 0) for row in controls),
            'proposed_threshold': result['extra_rates'][metric]['threshold'],
            'rationale': result['extra_rates'][metric]['rule'],
        }
    for metric in ('mean_fare_amount', 'mean_trip_distance', 'mean_tip_pct', 'mean_duration_minutes'):
        values = [float(row[metric]) for row in controls if row.get(metric) is not None]
        result['proposal_observations'][metric] = {
            'clean_control_min': min(values), 'clean_control_median': median(values), 'clean_control_max': max(values),
            'allowed_relative_deviation': result['drift'][metric]['allowed_relative_deviation'],
            'rationale': result['drift'][metric]['rule'],
        }
    result['proposal_observations']['aggregate_tip_rate'] = {
        'clean_control_median': tip_center,
        'allowed_relative_deviation': result['extra_drift']['aggregate_tip_rate']['allowed_relative_deviation'],
        'rationale': result['extra_drift']['aggregate_tip_rate']['rule'],
    }
    result['proposal'] = {
        'version': 2,
        'status': 'proposed_not_default',
        'chosen_after_viewing_v1_matrix': True,
        'expectations_changed': False,
        'sample_reference': 'three clean controls, each 20,000 rows from demo-only seeded samples',
        'warning': 'Post-hoc proposal; v2 detection results are optimistic and are not an independent validation.'
    }
    return result


def main() -> int:
    import json
    import yaml

    root = Path('/workspace') if Path('/workspace').exists() else Path(__file__).resolve().parents[1]
    dbt_dir = Path('/dbt') if Path('/dbt').exists() else root / 'dbt'
    default_path = dbt_dir / 'dq_thresholds.yml'
    metrics_path = root / 'results/phase5_injection_metrics.json'
    output_path = dbt_dir / 'dq_thresholds_v2_proposed.yml'
    matrix_path = root / 'results/phase5_injection_matrix.json'
    if not matrix_path.exists():
        raise RuntimeError('v1 injection matrix must be written before proposing v2 thresholds')
    v1_matrix = json.loads(matrix_path.read_text(encoding='utf-8'))
    if 'v1' not in v1_matrix:
        raise RuntimeError('v1 injection matrix section is missing')
    defaults = yaml.safe_load(default_path.read_text(encoding='utf-8'))
    metrics = json.loads(metrics_path.read_text(encoding='utf-8'))['metrics_rows']
    proposal = propose_v2(defaults, metrics)
    proposal['proposal']['v1_matrix_sha256'] = __import__('hashlib').sha256(matrix_path.read_bytes()).hexdigest()
    proposal['proposal']['v1_detection_rate'] = v1_matrix['v1']['summary']['detection_rate']
    proposal['proposal']['v1_false_negative_count'] = len(v1_matrix['v1']['summary']['false_negatives'])
    proposal['proposal']['v1_false_positive_count'] = len(v1_matrix['v1']['summary']['false_positives'])
    output_path.write_text(yaml.safe_dump(proposal, sort_keys=False), encoding='utf-8')
    print(json.dumps({'status': proposal['proposal']['status'], 'output': str(output_path), 'posthoc': proposal['proposal']['chosen_after_viewing_v1_matrix'], 'expectations_changed': proposal['proposal']['expectations_changed']}, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
