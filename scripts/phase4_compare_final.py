import json
from pathlib import Path
from datetime import datetime, timezone
from phase4_audit_utils import compare_table

base=json.loads(Path('results/phase4_baseline.json').read_text(encoding='utf-8-sig'))
actual=json.loads(Path('results/phase4_final_baseline_actual.json').read_text(encoding='utf-8-sig'))
tables={}
for n,b in base['tables'].items():
    a=actual['tables'][n]
    tables[n]=compare_table(b,a)
out={'status':'passed' if all(x['identical'] for x in tables.values()) else 'failed','generated_at_utc':datetime.now(timezone.utc).isoformat(),
  'comparison':'after 4.5b, 4.5c and 4.5d','baseline_result':'results/phase4_baseline.json','actual_result':'results/phase4_final_baseline_actual.json',
  'tables':tables,'all_identical':all(x['identical'] for x in tables.values())}
Path('results/phase4_final_baseline_parity.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'all_identical':out['all_identical'],'tables':{k:v['identical'] for k,v in tables.items()}},separators=(',',':')))
