import json, shutil
from datetime import datetime
from pathlib import Path
from phase4_audit_utils import compare_table

root=Path(__file__).resolve().parents[1]; results=root/'results'
state=json.loads((results/'phase4_runner_state.json').read_text(encoding='utf-8-sig'))
baseline=json.loads((results/'phase4_baseline.json').read_text(encoding='utf-8-sig'))
actual=json.loads((results/'phase4_backfill_baseline_actual.json').read_text(encoding='utf-8-sig'))
bronze=json.loads((results/'phase4_bronze_invariants.json').read_text(encoding='utf-8-sig'))
tables={}
for name, ref in baseline['tables'].items():
    got=actual['tables'][name]
    tables[name]=compare_table(ref,got)
all_identical=all(x['identical'] for x in tables.values())
parts=list(state['partitions'].values())
batch_files=[json.loads((results/f'phase4_backfill_batch_{i}.json').read_text(encoding='utf-8-sig')) for i in range(1,5)]
wall=(datetime.fromisoformat(batch_files[-1]['finished_at_utc'].replace('Z','+00:00'))-datetime.fromisoformat(batch_files[0]['started_at_utc'].replace('Z','+00:00'))).total_seconds()
full={'status':'passed' if all_identical and bronze['status']=='passed' else 'failed','purpose':'Phase 4.5a user-run full backfill audit assembled from runner state and batch result files',
 'execution_mode':'scripts/phase4_backfill_runner.py in four sequential batches; Dagster partition_pipeline_job runs were launched one partition at a time',
 'partition_order':[x['partition'] for x in parts],'partition_count':len(parts),'partitions':parts,'reset_history':state.get('resets',[]),
 'batch_files':[f'results/phase4_backfill_batch_{i}.json' for i in range(1,5)],'comparison':{'reference':'results/phase4_baseline.json','actual':'results/phase4_backfill_baseline_actual.json','tables':tables,'all_identical':all_identical},
 'bronze_invariants':bronze,'batch_started_at_utc':batch_files[0]['started_at_utc'],'batch_finished_at_utc':batch_files[-1]['finished_at_utc'],'backfill_wall_seconds':wall,
 'partition_duration_seconds':{'minimum':min(x['duration_seconds'] for x in parts),'maximum':max(x['duration_seconds'] for x in parts)}}
old=results/'phase4_full_backfill.json'; archive=results/'phase4_full_backfill_failed_attempt.json'
if old.exists() and not archive.exists(): shutil.copy2(old,archive)
(results/'phase4_full_backfill.json').write_text(json.dumps(full,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':full['status'],'tables':tables,'bronze_status':bronze['status'],'backfill_wall_seconds':wall,'duration_range':full['partition_duration_seconds'],'archive':archive.exists()},separators=(',',':')))
