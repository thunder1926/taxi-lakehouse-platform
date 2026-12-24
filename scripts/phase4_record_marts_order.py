import json, urllib.request
from pathlib import Path

def run(rid):
    q='query($id:ID!){runOrError(runId:$id){... on Run{runId status startTime endTime assetMaterializations{assetKey{path}}}}}'
    b=json.dumps({'query':q,'variables':{'id':rid}}).encode(); req=urllib.request.Request('http://localhost:3000/graphql',data=b,headers={'Content-Type':'application/json'})
    d=json.loads(urllib.request.urlopen(req,timeout=30).read())
    if d.get('errors'): raise RuntimeError(d['errors'])
    return d['data']['runOrError']
s=json.loads(Path('results/phase4_runner_state.json').read_text(encoding='utf-8-sig'))
last=run(s['partitions']['2024-01-01']['run_id'])
m=json.loads(Path('results/phase4_marts_materialization.json').read_text(encoding='utf-8-sig'))
mr=m['run']; m.update({'last_partition_run':last,'marts_started_after_last_partition':mr['startTime']>last['endTime'],'all_three_marts_materialized':len(mr.get('assetMaterializations',[]))==3})
Path('results/phase4_marts_materialization.json').write_text(json.dumps(m,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'last_partition_run_id':last['runId'],'last_partition_end':last['endTime'],'marts_run_id':mr['runId'],'marts_start':mr['startTime'],'after':m['marts_started_after_last_partition'],'marts_count':len(mr.get('assetMaterializations',[]))},separators=(',',':')))
