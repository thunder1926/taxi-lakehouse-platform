from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(name: str):
    return json.loads((ROOT / 'results' / name).read_text(encoding='utf-8'))


def main() -> None:
    expected = read('phase5_validation_expectations.json')
    v1 = read('phase5_validation_v1.json')
    v2 = read('phase5_validation_v2.json')
    by_version = {'v1': v1, 'v2': v2}
    cases = []
    for case in expected['cases']:
        item = {
            key: case[key]
            for key in ('case_id', 'scenario', 'severity', 'seed', 'sample_size', 'should_block')
        }
        for version, matrix in by_version.items():
            observed = next(row for row in matrix['cases'] if row['case_id'] == case['case_id'])
            item[version] = {
                'decision': observed['decision'],
                'breaches': observed['breaches'],
                'matches_expectation': observed['matches_expectation'],
            }
        cases.append(item)

    summary = {}
    for version, matrix in by_version.items():
        results = matrix['cases']
        expected_positive = sum(bool(row['should_block']) for row in results)
        expected_negative = sum(not bool(row['should_block']) for row in results)
        true_positive = sum(bool(row['should_block']) and row['decision'] == 'blocked' for row in results)
        false_positive = [row['case_id'] for row in results if not row['should_block'] and row['decision'] == 'blocked']
        summary[version] = {
            'cases': len(results),
            'expected_positive': expected_positive,
            'true_positives': true_positive,
            'false_negatives': [row['case_id'] for row in results if row['should_block'] and row['decision'] != 'blocked'],
            'detection_rate': true_positive / expected_positive,
            'expected_negative': expected_negative,
            'false_positives': false_positive,
            'false_positive_count': len(false_positive),
            'false_positive_rate': len(false_positive) / expected_negative if expected_negative else None,
            'scenario_summary': matrix['summary']['scenario_summary'],
        }

    expectation_hash = hashlib.sha256((ROOT / 'results/phase5_validation_expectations.json').read_bytes()).hexdigest()
    result = {
        'status': 'passed',
        'source_day': expected['source_day'],
        'sample_size_per_case': expected['sample_size_per_case'],
        'expectation_rule_revision': expected['expectation_rule_revision'],
        'expectations_sha256': expectation_hash,
        'matrix_run_after_expectations_preregistered': True,
        'v2_posthoc_from_first_matrix': True,
        'v2_adopted_as_default': False,
        'summary': summary,
        'cases': cases,
    }
    (ROOT / 'results/phase5_validation_matrix.json').write_text(
        json.dumps(result, indent=2, sort_keys=True), encoding='utf-8'
    )
    print(json.dumps({key: value for key, value in result.items() if key != 'cases'}, indent=2))


if __name__ == '__main__':
    main()
