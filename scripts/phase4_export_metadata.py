import json, urllib.request, time
from datetime import datetime, timezone
from pathlib import Path

def gql(q, variables=None):
    body=json.dumps({'query':q,'variables':variables or {}}).encode()
    req=urllib.request.Request('http://localhost:3000/graphql',data=body,headers={'Content-Type':'application/json'})
    data=json.loads(urllib.request.urlopen(req,timeout=60).read())
    if data.get('errors'): raise RuntimeError(data['errors'])
    return data['data']

started_monotonic=time.monotonic(); stamp=datetime.now(timezone.utc).isoformat()
q='query{workspaceOrError{... on Workspace{locationEntries{name loadStatus locationOrLoadError{... on RepositoryLocation{repositories{name assetNodes{assetKey{path} dependencyKeys{path} isMaterializable isObservable}}}}}}}}'
ws=gql(q)['workspaceOrError']; assets=[]; locations=[]
for loc in ws.get('locationEntries',[]):
    locations.append({'name':loc.get('name'),'load_status':loc.get('loadStatus'),'error':loc.get('locationOrLoadError',{}).get('message')})
    for repo in loc.get('locationOrLoadError',{}).get('repositories',[]):
        for node in repo.get('assetNodes',[]):
            assets.append({'asset_key':'/'.join(node['assetKey']['path']),'dependencies':sorted('/'.join(x['path']) for x in node.get('dependencyKeys',[])),
                           'is_materializable':node.get('isMaterializable'),'is_observable':node.get('isObservable')})
forbidden=[x['asset_key'] for x in assets if any(t in x['asset_key'].lower() for t in ('spike','probe'))]
Path('results/phase4_asset_graph.json').write_text(json.dumps({'status':'passed' if not forbidden else 'failed','generated_at_utc':stamp,'locations':locations,'asset_count':len(assets),'assets':sorted(assets,key=lambda x:x['asset_key']),'forbidden_spike_or_probe_assets':forbidden},indent=2)+'\n',encoding='utf-8')
state=json.loads(Path('results/phase4_runner_state.json').read_text(encoding='utf-8-sig'))
ids=[(k,v['run_id']) for k,v in state['partitions'].items()]
ids.append(('marts','891aa5b0-20a5-4886-a815-c348f08d2c6c'))
dq='query($id:ID!){runOrError(runId:$id){... on Run{runId status startTime endTime stepStats{stepKey status} assetMaterializations{assetKey{path} partition metadataEntries{label __typename ... on IntMetadataEntry{intValue} ... on FloatMetadataEntry{floatValue} ... on TextMetadataEntry{text} ... on BoolMetadataEntry{boolValue}}}}}}'
materializations=[]
for label,rid in ids:
    run=gql(dq,{'id':rid})['runOrError']
    for m in run.get('assetMaterializations',[]):
        md={}
        for e in m.get('metadataEntries',[]):
            for key in ('intValue','floatValue','text','boolValue'):
                if e.get(key) is not None: md[e['label']]=e[key]; break
        materializations.append({'source_label':label,'run_id':rid,'run_status':run['status'],'start_time':run.get('startTime'),'end_time':run.get('endTime'),
             'asset_key':'/'.join(m['assetKey']['path']),'partition':m.get('partition'),'metadata':md})
out={'status':'passed' if len(state['partitions'])==32 and len(materializations)>0 else 'failed','generated_at_utc':stamp,
     'finished_at_utc':datetime.now(timezone.utc).isoformat(),'elapsed_seconds':round(time.monotonic()-started_monotonic,3),
     'partition_count':32,'materialization_count':len(materializations),'materializations':materializations}
Path('results/phase4_partition_metadata.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'graph_asset_count':len(assets),'forbidden':forbidden,'partition_materializations':len(materializations),'metadata_status':out['status']},separators=(',',':')))
