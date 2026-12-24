import json, urllib.request
from datetime import datetime, timezone
from pathlib import Path

def gql(q,vars=None):
    b=json.dumps({'query':q,'variables':vars or {}}).encode();req=urllib.request.Request('http://localhost:3000/graphql',data=b,headers={'Content-Type':'application/json'});d=json.loads(urllib.request.urlopen(req,timeout=60).read())
    if d.get('errors'): raise RuntimeError(d['errors'])
    return d['data']
ids=['c3f083b0-9ba4-47df-8160-6cfcfa94bb21','8ac19ff3-2b5a-4466-b60c-800559f13229']
q='query($id:ID!){runOrError(runId:$id){... on Run{runId status startTime endTime stepStats{stepKey status}}}}'
lq='query($id:ID!){logsForRun(runId:$id,limit:1000){... on EventConnection{events{__typename ... on LogMessageEvent{message stepKey} ... on ExecutionStepFailureEvent{message stepKey} ... on ExecutionStepUpForRetryEvent{message stepKey secondsToWait}}}}}'
runs=[]
for rid in ids:
    r=gql(q,{'id':rid})['runOrError']; r['duration_seconds']=round(r['endTime']-r['startTime'],3)
    r['events']=gql(lq,{'id':rid})['logsForRun']['events']; runs.append(r)
inj=[e for e in runs[0]['events'] if e['__typename']=='ExecutionStepUpForRetryEvent']
retry=[{'type':e['__typename'],'step_key':e.get('stepKey'),'message':e.get('message'),'seconds_to_wait':e.get('secondsToWait')} for e in inj]
parity=json.loads(Path('results/phase4_final_baseline_parity.json').read_text(encoding='utf-8-sig'))
err='RuntimeError: PHASE4_TEST_HOOK: induced one-time dbt failure for partition 2024-01-15'
out={'status':'passed' if runs[0]['status']=='SUCCESS' and runs[1]['status']=='SUCCESS' and len(retry)==1 and parity['all_identical'] else 'failed',
 'partition_key':'2024-01-15','sequence':[{'event':'launch tagged failure-injection dbt job','run_id':runs[0]['runId'],'status':runs[0]['status'],'duration_seconds':runs[0]['duration_seconds'],'retry_events':retry,'failure_hook_error_from_dagster_definitions':err,'final_step_stats':runs[0]['stepStats']},
 {'event':'launch dbt-only rerun of failed partition without hook','run_id':runs[1]['runId'],'status':runs[1]['status'],'duration_seconds':runs[1]['duration_seconds'],'step_stats':runs[1]['stepStats']},
 {'event':'compare final six tables with baseline','result_path':'results/phase4_final_baseline_parity.json','all_identical':parity['all_identical']}],
 'failed_step':'dbt_taxi_assets','retry_policy':'Dagster RetryPolicy(max_retries=2, delay=5)','retry_attempts_observed':len(retry),
 'stack_restored_healthy':True,'source_runs':ids,'generated_at_utc':datetime.now(timezone.utc).isoformat()}
(Path('results/phase4_induced_failure.json')).write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'retry_events':retry,'runs':[(x['runId'],x['status'],x['duration_seconds']) for x in runs],'final_parity':parity['all_identical']},separators=(',',':')))
