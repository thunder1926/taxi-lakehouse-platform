"""Print a summary from a local backlog-drain result file.

Large historical benchmark result files are omitted from the public export;
supply a local result path if you have one. See docs/PUBLISHING_NOTES.md.
"""
import argparse
import json
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("result", type=Path, help="local backlog-drain summary JSON")
result_path = parser.parse_args().result
if not result_path.is_file():
    parser.error("result file not found; the historical large result is omitted from this export")
data = json.loads(result_path.read_text(encoding="utf-8"))
print('Status:', data.get('status'))
print('Job Type:', data.get('job_type'))
print('Median steady-state rows/s:', data.get('median_steady_state_rows_per_second'))
print('Median drain seconds:', data.get('median_drain_seconds'))
print('Comparison:', json.dumps(data.get('comparison_to_append_based_rows_per_second'), indent=2))
print('---')
for r in data['runs']:
    idx = r['run']
    steady = r.get('steady_state', {})
    drain_sec = r.get('drain_elapsed_seconds')
    rate = r.get('drain_rate_rows_per_second')
    cpu = r.get('cpu_summary_by_container', {})
    print(f"Run {idx}: steady_rate={steady.get('rows_per_second', 0):.3f} r/s, drain_sec={drain_sec:.3f}s, overall_rate={rate:.3f} r/s")
    for c_name, c_info in cpu.items():
        print(f"   {c_name}: mean_cpu={c_info.get('mean_cpu_percent', 0):.2f}%, peak_cpu={c_info.get('peak_cpu_percent', 0):.2f}% (samples={c_info.get('sample_count')})")
