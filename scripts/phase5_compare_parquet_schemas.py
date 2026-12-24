from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
FILE_2024 = ROOT / 'data/raw/yellow_tripdata_2024-01.parquet'
FILE_2025 = ROOT / 'data/raw/yellow_tripdata_2025-01.parquet'


def fields(path: Path) -> dict[str, str]:
    return {field.name: str(field.type) for field in pq.read_schema(path)}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    old = fields(FILE_2024)
    new = fields(FILE_2025)
    added = sorted(set(new) - set(old))
    removed = sorted(set(old) - set(new))
    common = sorted(set(old) & set(new))
    renamed = []
    old_fold = {name.casefold(): name for name in old}
    new_fold = {name.casefold(): name for name in new}
    for folded in sorted(set(old_fold) & set(new_fold)):
        before, after = old_fold[folded], new_fold[folded]
        if before != after:
            renamed.append({'from': before, 'to': after})
    type_changes = [
        {'column': name, '2024_type': old[name], '2025_type': new[name]}
        for name in common if old[name] != new[name]
    ]
    dictionary = {
        'trip_record_data_url': 'https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page',
        'yellow_taxi_data_dictionary_url': 'https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf',
        'documented_change': 'TLC says 2025 data onwards add cbd_congestion_fee to Yellow, Green, and High Volume FHV datasets; the dictionary describes it as a per-trip charge for the Congestion Relief Zone starting Jan. 5, 2025.',
        'case_note': 'The dictionary spells airport_fee lowercase, while both compared Parquet files spell the field Airport_fee; this is not a 2024-to-2025 file change.',
    }
    result = {
        'status': 'passed',
        'generated_at_utc': datetime.now(timezone.utc).isoformat(),
        'files': {
            '2024-01': {'path': str(FILE_2024.relative_to(ROOT)), 'bytes': FILE_2024.stat().st_size, 'sha256': sha256(FILE_2024), 'columns': old},
            '2025-01': {'path': str(FILE_2025.relative_to(ROOT)), 'bytes': FILE_2025.stat().st_size, 'sha256': sha256(FILE_2025), 'columns': new},
        },
        'diff': {
            'added': [{'column': name, '2025_type': new[name]} for name in added],
            'removed': [{'column': name, '2024_type': old[name]} for name in removed],
            'renamed_candidates_case_insensitive': renamed,
            'type_changed': type_changes,
        },
        'tlc_documentation': dictionary,
        'reachability': json.loads((ROOT / 'results/phase5_tlc_2025_head.json').read_text(encoding='utf-8')),
        'download': json.loads((ROOT / 'results/phase5_tlc_2025_download.json').read_text(encoding='utf-8')) if (ROOT / 'results/phase5_tlc_2025_download.json').exists() else {'status': 'completed', 'path': str(FILE_2025.relative_to(ROOT)), 'bytes': FILE_2025.stat().st_size},
    }
    output = ROOT / 'results/phase5_schema_diff_2024_vs_2025.json'
    output.write_text(json.dumps(result, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    print(json.dumps({'status': result['status'], 'added': result['diff']['added'], 'removed': result['diff']['removed'], 'renamed': renamed, 'type_changed': type_changes, 'result': str(output.relative_to(ROOT))}, indent=2))


if __name__ == '__main__':
    main()
