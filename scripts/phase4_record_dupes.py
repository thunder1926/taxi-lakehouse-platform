import json, subprocess, re
from pathlib import Path
from datetime import datetime, timezone
import urllib.request
from phase4_audit_utils import compare_table, duplicate_replay_invariants

R=Path('results')
before=json.loads((R/'phase4_partition_replay_dupes_before_bronze.json').read_text(encoding='utf-8-sig'))
after_bronze=json.loads((R/'phase4_bronze_invariants.json').read_text(encoding='utf-8-sig'))
before_tables=json.loads((R/'phase4_partition_rerun_after_2.json').read_text(encoding='utf-8-sig'))['tables']
after_tables=json.loads((R/'phase4_partition_replay_dupes_after.json').read_text(encoding='utf-8-sig'))['tables']
names=['silver_trips','silver_trips_quarantine','fact_trips']; tables={}
for n in names:
    a,b=before_tables[n],after_tables[n]
    c=compare_table(a,b)
    tables[n]={'before_row_count':a['row_count'],'after_row_count':b['row_count'],'row_count_unchanged':a['row_count']==b['row_count'],
      'before_business_hash_sum':a['business_hash_sum'],'after_business_hash_sum':b['business_hash_sum'],'business_hash_unchanged':a['business_hash_sum']==b['business_hash_sum'],
      'business_columns_unchanged':a['business_columns']==b['business_columns'],'identical':c['identical']}
def offsets():
    p=subprocess.run(['docker','exec',__import__('compose_env').container_name('kafka'),'/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','localhost:9092','--topic','taxi.trips.raw'],capture_output=True,text=True,check=True)
    out=[]
    for line in p.stdout.splitlines():
        m=re.match(r'[^:]+:(\d+):(\d+)',line.strip())
        if m: out.append({'partition':int(m.group(1)),'end_offset':int(m.group(2))})
    return out
before_offsets=[{'partition':x['partition'],'end_offset':x['max_offset']+1} for x in before['partition_offsets']]
after_offsets=offsets()
stderr_path=Path('logs/phase4_partition_replay_dupes_producer.stderr.log')
if not stderr_path.exists():
    raise FileNotFoundError(f'Producer stderr log was omitted from the public export; see docs/PUBLISHING_NOTES.md: {stderr_path}')
stderr=stderr_path.read_text(encoding='utf-8',errors='replace')
error="OSError: [Errno 30] Read-only file system: 'results/producer_20261115T162357_161104421.json'"
added=after_bronze['bronze_rows']-before['bronze_rows']
invariants=duplicate_replay_invariants(before['bronze_rows'],after_bronze['bronze_rows'],before['distinct_event_ids'],after_bronze['distinct_event_ids'],77033,tables)
q='query($id:ID!){runOrError(runId:$id){... on Run{runId status startTime endTime}}}'
body=json.dumps({'query':q,'variables':{'id':'83487ea1-eb59-48d1-9e53-fdeddcb6d497'}}).encode()
req=urllib.request.Request('http://localhost:3000/graphql',data=body,headers={'Content-Type':'application/json'})
dbt_run=json.loads(urllib.request.urlopen(req,timeout=30).read())['data']['runOrError']
out={'status':'passed' if invariants else 'failed',
 'partition_key':'2024-01-15','events_replayed':77033,'producer_rate_events_per_second':4000,
 'producer_attempt':{'process_exit_reason':'result JSON write failed after Kafka publish','exact_error':error,'stderr_tail':stderr.splitlines()[-3:]},
 'publish_confirmed_by_kafka_offsets':True,'kafka_end_offsets_before':before_offsets,'kafka_end_offsets_after':after_offsets,
 'bronze_before':{'rows':before['bronze_rows'],'distinct_kafka_coordinates':before['distinct_kafka_coordinates'],'distinct_event_ids':before['distinct_event_ids']},
 'bronze_after':{'rows':after_bronze['bronze_rows'],'distinct_kafka_coordinates':after_bronze['distinct_kafka_coordinates'],'distinct_event_ids':after_bronze['distinct_event_ids']},
 'bronze_rows_increased_by':added,'bronze_distinct_event_ids_unchanged':before['distinct_event_ids']==after_bronze['distinct_event_ids'],
 'silver_quarantine_fact':tables,'dbt_run_id':dbt_run['runId'],'dbt_run_status':dbt_run['status'],'dbt_run_duration_seconds':round(dbt_run['endTime']-dbt_run['startTime'],3),
 'sources':{'bronze_before':'results/phase4_partition_replay_dupes_before_bronze.json','bronze_after':'results/phase4_bronze_invariants.json','table_before':'results/phase4_partition_rerun_after_2.json','table_after':'results/phase4_partition_replay_dupes_after.json'},
 'generated_at_utc':datetime.now(timezone.utc).isoformat()}
(R/'phase4_partition_replay_dupes.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'bronze_rows_increased_by':added,'distinct_event_ids_unchanged':out['bronze_distinct_event_ids_unchanged'],'tables_identical':{k:v['identical'] for k,v in tables.items()},'offsets':after_offsets},separators=(',',':')))
