import json
from pathlib import Path
from datetime import datetime, timezone

R=Path('results'); names=['silver_trips','silver_trips_quarantine','fact_trips']
base=json.loads((R/'phase4_backfill_baseline_actual.json').read_text(encoding='utf-8-sig'))
after=[json.loads((R/f'phase4_partition_rerun_after_{i}.json').read_text(encoding='utf-8-sig')) for i in (1,2)]
runs=[('986156cc-ae4b-4de9-9d65-067c2418e49e',1794757185.043555,1794757256.897545),('1775f19f-48d8-4e3e-8dac-5b5816155abe',1794758407.750252,1794758482.660499)]
rows=[]
for i,(rid,start,end) in enumerate(runs,1):
    vals={}
    for n in names:
        b=base['tables'][n]; a=after[i-1]['tables'][n]
        vals[n]={'before_row_count':b['row_count'],'after_row_count':a['row_count'],'row_count_unchanged':b['row_count']==a['row_count'],
          'before_business_hash_sum':b['business_hash_sum'],'after_business_hash_sum':a['business_hash_sum'],'business_hash_unchanged':b['business_hash_sum']==a['business_hash_sum'],
          'business_columns_unchanged':b['business_columns']==a['business_columns'],'identical':b['row_count']==a['row_count'] and b['business_hash_sum']==a['business_hash_sum'] and b['business_columns']==a['business_columns']}
    rows.append({'attempt':i,'run_id':rid,'status':'SUCCESS','duration_seconds':round(end-start,3),'tables':vals,'all_unchanged':all(v['identical'] for v in vals.values())})
out={'status':'passed' if all(x['all_unchanged'] for x in rows) else 'failed','partition_key':'2024-01-15','input_data_replayed':False,'snapshots':{'before':'results/phase4_backfill_baseline_actual.json','after':['results/phase4_partition_rerun_after_1.json','results/phase4_partition_rerun_after_2.json']},'runs':rows}
(R/'phase4_partition_rerun.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'runs':rows},separators=(',',':')))
