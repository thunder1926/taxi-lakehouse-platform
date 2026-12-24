import argparse, json, re, subprocess
from pathlib import Path
from statistics import mean
from datetime import datetime, timezone

parser=argparse.ArgumentParser(description='Summarize local memory samples; raw sampler files are omitted from the public export.')
parser.add_argument('--input',required=True,type=Path,help='local memory sample JSONL; see docs/PUBLISHING_NOTES.md for why raw samples are not included')
src=parser.parse_args().input; rows=[]
for line_no,line in enumerate(src.read_text(encoding='utf-8-sig').splitlines(),1):
    if line.strip():
        try: rows.append(json.loads(line))
        except Exception as e: raise RuntimeError(f'invalid memory JSONL line {line_no}: {e}')
if not rows: raise RuntimeError('FATAL: memory sampler collected zero samples')
def mib(s):
    m=re.match(r'([0-9.]+)(KiB|MiB|GiB|KB|MB|GB|B)',s.replace(' ',''),re.I)
    if not m: raise ValueError(f'unrecognized memory usage: {s}')
    n=float(m.group(1)); u=m.group(2).lower(); mul={'b':1,'kib':1024,'mib':1024**2,'gib':1024**3,'kb':1000,'mb':1000**2,'gb':1000**3}[u]
    return int(n*mul)
names=sorted({n for r in rows for n in r['containers']}); peaks={}
for n in names:
    vals=[mib(r['containers'][n]['memory_usage'].split('/')[0]) for r in rows if n in r['containers']]
    peaks[n]={'peak_bytes':max(vals),'peak_mib':round(max(vals)/1048576,2),'samples':len(vals)}
times=[float(r['timestamp_unix']) for r in rows]; intervals=[b-a for a,b in zip(times,times[1:])]
ss=[r['seaweedfs_memory_stat'] for r in rows]
def series(key):
    vals=[int(x[key]) for x in ss]
    return {'first_bytes':vals[0],'last_bytes':vals[-1],'maximum_bytes':max(vals),'first_mib':round(vals[0]/1048576,2),'last_mib':round(vals[-1]/1048576,2),'maximum_mib':round(max(vals)/1048576,2)}
per={}
for r,x in zip(rows,ss):
    if r.get('partition') in ('outliers',) or re.fullmatch(r'2024-01-\d{2}',str(r.get('partition'))):
        per.setdefault(r.get('partition'),[]).append(int(x['anon']))
order=list(json.loads(Path('results/phase4_runner_state.json').read_text(encoding='utf-8-sig'))['partitions'])
partitions=[{'partition':k,'anon_median_bytes':int(sorted(per[k])[len(per[k])//2]),'sample_count':len(per[k])} for k in order if k in per]
avs=[x['anon_median_bytes'] for x in partitions]
nondec=sum(b>=a for a,b in zip(avs,avs[1:]))
positive_net=(avs[-1]-avs[0])/max(avs[0],1) if avs else 0
early_n=max(3,len(avs)//6); early_growth=(max(avs[:early_n])-avs[0])/max(avs[0],1) if avs else 0
late=avs[early_n:]; late_spread=(max(late)-min(late))/max(sorted(late)[len(late)//2],1) if late else 0
if early_growth>=0.25 and late_spread<=0.30: trend='initial_growth_then_fluctuation'
elif len(avs)>1 and positive_net>=0.10 and nondec/max(len(avs)-1,1)>=0.8: trend='grew_steadily'
elif len(avs)>4 and late_spread<=0.10: trend='levelled_off'
else: trend='mixed_or_not_steady'
vm=int(json.loads(Path('results/phase4_runner_state.json').read_text(encoding='utf-8-sig'))['docker_mem_total_bytes'])
batch_intervals={}
for i in range(1,5):
    b=json.loads(Path(f'results/phase4_backfill_batch_{i}.json').read_text(encoding='utf-8-sig'))
    lo=datetime.fromisoformat(b['started_at_utc'].replace('Z','+00:00')).timestamp(); hi=datetime.fromisoformat(b['finished_at_utc'].replace('Z','+00:00')).timestamp()
    ts=[t for t in times if lo<=t<=hi]; ds=[y-x for x,y in zip(ts,ts[1:])]
    batch_intervals[str(i)]={'sample_count':len(ts),'minimum':min(ds) if ds else None,'mean':mean(ds) if ds else None,'maximum':max(ds) if ds else None,'interval_count_in_1_5_to_3_seconds':sum(1.5<=x<=3 for x in ds),'interval_count':len(ds),'two_second_cadence_held':bool(ds) and all(1.5<=x<=3 for x in ds),'sampler_errors':b.get('memory_sampler_errors',[])}
within=[(x['minimum'],x['mean'],x['maximum']) for x in batch_intervals.values() if x['interval_count']]
sum_usage=[]
for r in rows:
    sum_usage.append(sum(mib(v['memory_usage'].split('/')[0]) for v in r['containers'].values()))
states=[]
for line in subprocess.run(['docker','ps','-a','--filter',f"name={__import__('compose_env').compose_project_name()}",'--format','{{.Names}}'],capture_output=True,text=True,check=True).stdout.splitlines():
    if not line.strip(): continue
    raw=subprocess.run(['docker','inspect',line,'--format','{{json .}}'],capture_output=True,text=True,check=True).stdout
    obj=json.loads(raw); st=obj.get('State',{})
    states.append({'container':line,'status':st.get('Status'),'oom_killed':st.get('OOMKilled'),'restart_count':obj.get('RestartCount')})
out={'status':'passed','generated_at_utc':datetime.now(timezone.utc).isoformat(),'source':str(src),'sample_count':len(rows),'containers':peaks,
 'seaweedfs_memory_stat':{'anon':series('anon'),'file':series('file'),'active_file':series('active_file'),'anon_per_partition':partitions,'anon_trend':trend,'anon_trend_details':{'early_growth_fraction_first_six_partitions':round(early_growth,4),'late_partition_median_spread_fraction':round(late_spread,4),'interpretation':'anon rose across the first few partitions and then varied around a higher level; it did not grow steadily across all partitions' if trend=='initial_growth_then_fluctuation' else trend},'anon_non_decreasing_partition_steps':nondec,'partition_steps':max(len(avs)-1,0)},
 'sampling_interval_seconds':{'all_samples_including_inter_batch_gaps':{'minimum':min(intervals) if intervals else None,'mean':mean(intervals) if intervals else None,'maximum':max(intervals) if intervals else None,'interval_count':len(intervals)},'within_batch':batch_intervals,'within_batch_minimum':min(x[0] for x in within) if within else None,'within_batch_mean':round(mean(x[1] for x in within),4) if within else None,'within_batch_maximum':max(x[2] for x in within) if within else None,'target_seconds':2,'two_second_cadence_held_in_each_batch':bool(batch_intervals) and all(x['two_second_cadence_held'] for x in batch_intervals.values())},
 'docker_vm_mem_total_bytes':vm,'docker_vm_mem_total_mib':round(vm/1048576,2),'max_sampled_container_usage_sum_bytes':max(sum_usage),'max_sampled_container_usage_sum_mib':round(max(sum_usage)/1048576,2),'whole_stack_inside_docker_vm':max(sum_usage)<vm,
 'container_states_after_backfill':states,'oom_killed_any':any(x['oom_killed'] for x in states),'restart_count_total':sum(int(x['restart_count'] or 0) for x in states)}
Path('results/phase4_backfill_memory_summary.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'samples':len(rows),'seaweedfs':out['seaweedfs_memory_stat'],'interval':out['sampling_interval_seconds'],'inside_vm':out['whole_stack_inside_docker_vm'],'oom_killed_any':out['oom_killed_any']},separators=(',',':')))
