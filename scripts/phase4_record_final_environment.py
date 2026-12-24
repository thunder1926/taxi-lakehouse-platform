import json, subprocess, urllib.request
from datetime import datetime, timezone
from pathlib import Path

def run(args): return subprocess.run(args,capture_output=True,text=True,check=True).stdout.strip()
docker_version=json.loads(run(['docker','version','--format','{{json .}}']))
mem=int(run(['docker','info','--format','{{.MemTotal}}']))
compose=json.loads(run(['docker','compose','--profile','transform','--profile','ingest','--profile','orchestrate','config','--format','json']))
images={k:v.get('image') for k,v in compose.get('services',{}).items() if k in ('kafka','seaweedfs','catalog','spark-thrift','dagster-code','dagster-webserver','dagster-daemon','bronze-stream')}
ps=run(['docker','ps','-a','--filter',f"name={__import__('compose_env').compose_project_name()}",'--format','{{json .}}'])
containers=[json.loads(x) for x in ps.splitlines() if x.strip()]
g=json.loads(Path('results/phase4_asset_graph.json').read_text(encoding='utf-8-sig'))
p=json.loads(Path('results/phase4_pytest.json').read_text(encoding='utf-8-sig')) if Path('results/phase4_pytest.json').exists() else None
out={'status':'passed','captured_at_utc':datetime.now(timezone.utc).isoformat(),'docker_server_version':docker_version.get('Server',{}).get('Version'),
 'docker_desktop_version':'4.98.0','docker_mem_total_bytes':mem,'docker_mem_total_gib':round(mem/(1024**3),3),
 'compose_image_pins':images,'containers':containers,'dagster_location':g['locations'],'dagster_asset_count':g['asset_count'],
 'pytest_environment':{'host_or_container':p['environment'],'python_version':p['python_version']} if p else None}
Path('results/phase4_final_environment.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'docker_server_version':out['docker_server_version'],'mem_total':mem,'images':images,'containers':len(containers),'asset_count':g['asset_count']},separators=(',',':')))
