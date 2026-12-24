"""Phase 4 Chunk 4: clean-room backfill and idempotency experiments.

Destructive resets here are explicitly authorized by docs/process/agent-briefs/TASK5.md 4.5. Every
reset and comparison is saved in results/. Run with `python -u` and redirect
stdout/stderr to a log when running the long experiment.
"""
from __future__ import annotations
import json, os, re, subprocess, sys, threading, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path
import compose_env

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
LOGS = ROOT / "logs"
GQL = "http://localhost:3000/graphql"
TOPIC = "taxi.trips.raw"
CODE = compose_env.container_name("dagster-code")
KAFKA = compose_env.container_name("kafka")
STREAM = compose_env.container_name("bronze-stream")
TABLES = ["silver_trips", "silver_trips_quarantine", "fact_trips",
          "mart_daily_revenue_by_borough", "mart_hourly_demand_by_zone",
          "mart_top_pickup_zones_daily"]
PARTITIONS = [f"2024-01-{d:02d}" for d in range(31, 0, -1)]
PARTITIONS.insert(15, "outliers")


def utc(): return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
def save(path, obj): Path(path).write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
def log(msg):
    line = f"[{utc()}] {msg}"
    print(line, flush=True)
    with (LOGS / "phase4_chunk4_runner.log").open("a", encoding="utf-8") as f: f.write(line + "\n")


def command(args, timeout=900, check=True):
    p = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    entry = {"command": args, "exit_code": p.returncode, "stdout_tail": p.stdout[-3000:], "stderr_tail": p.stderr[-3000:]}
    if check and p.returncode:
        raise RuntimeError(json.dumps(entry, ensure_ascii=False))
    return entry


def gql(query, variables=None):
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    req = urllib.request.Request(GQL, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp: result = json.loads(resp.read())
    if result.get("errors"): raise RuntimeError(f"GraphQL errors: {result['errors']}")
    return result["data"]


def run_job(job, partition=None, tags=None, timeout=3600):
    selector = {"repositoryLocationName": "taxi_pipeline", "repositoryName": "__repository__", "jobName": job}
    em = {"tags": []}
    if partition: em["tags"].append({"key": "dagster/partition", "value": partition})
    for k, v in (tags or {}).items(): em["tags"].append({"key": k, "value": v})
    q = """mutation($p: ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId status}} ... on RunConfigValidationInvalid{pipelineName errors{message reason}} ... on PythonError{message stack}}}"""
    out = gql(q, {"p": {"selector": selector, "executionMetadata": em}})["launchRun"]
    if out.get("__typename") != "LaunchRunSuccess": raise RuntimeError(f"Dagster launch failed: {out}")
    rid = out["run"]["runId"]
    status_q = """query($id:ID!){runOrError(runId:$id){__typename ... on Run{runId status startTime endTime stepStats{stepKey status}}}}"""
    start_wait = time.monotonic()
    while True:
        time.sleep(10)
        run = gql(status_q, {"id": rid})["runOrError"]
        if run.get("status") in ("SUCCESS", "FAILURE", "CANCELED"):
            break
        if time.monotonic() - start_wait > timeout: raise TimeoutError(f"Dagster run {rid} timed out after {timeout}s")
    detail_q = """query($id:ID!){runOrError(runId:$id){... on Run{runId status startTime endTime stepStats{stepKey status} assetMaterializations{assetKey{path} partition metadataEntries{label __typename ... on IntMetadataEntry{intValue} ... on FloatMetadataEntry{floatValue} ... on TextMetadataEntry{text} ... on BoolMetadataEntry{boolValue}}} eventConnection{events{__typename ... on ExecutionStepFailureEvent{message stepKey} ... on ExecutionStepUpForRetryEvent{message stepKey secondsToWait}}}}}}"""
    detail = gql(detail_q, {"id": rid})["runOrError"]
    if detail.get("status") != "SUCCESS": raise RuntimeError(f"Dagster run failed: {json.dumps(detail, ensure_ascii=False)}")
    detail["duration_seconds"] = round(float(detail["endTime"]) - float(detail["startTime"]), 3)
    detail["retry_events"] = [e for e in detail.get("eventConnection", {}).get("events", []) if e.get("__typename") == "ExecutionStepUpForRetryEvent"]
    detail["failure_events"] = [e for e in detail.get("eventConnection", {}).get("events", []) if e.get("__typename") == "ExecutionStepFailureEvent"]
    log(f"Dagster {job} partition={partition or '-'} {detail['status']} in {detail['duration_seconds']}s ({rid})")
    return detail


def metric_value(entry):
    for key in ("intValue", "floatValue", "text", "boolValue"):
        if key in entry and entry[key] is not None: return entry[key]
    return None

def describe_materializations(run):
    rows = []
    for m in run.get("assetMaterializations", []):
        rows.append({"asset_key": "/".join(m["assetKey"]["path"]), "partition": m.get("partition"),
                     "metadata": {x["label"]: metric_value(x) for x in m.get("metadataEntries", [])}})
    return rows


def capture_baseline(path):
    out_in_container = f"/workspace/results/{Path(path).name}"
    command(["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1", "scripts/phase4_baseline.py", out_in_container], timeout=900)
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))

def compare(ref, actual, names=TABLES):
    result = {}
    for name in names:
        a, b = ref["tables"][name], actual["tables"][name]
        count_match = a["row_count"] == b["row_count"]
        hash_match = a["business_hash_sum"] == b["business_hash_sum"]
        columns_match = a["business_columns"] == b["business_columns"]
        result[name] = {"baseline_row_count": a["row_count"], "actual_row_count": b["row_count"],
                        "row_count_match": count_match, "baseline_business_hash_sum": a["business_hash_sum"],
                        "actual_business_hash_sum": b["business_hash_sum"], "business_hash_match": hash_match,
                        "business_columns_match": columns_match, "identical": count_match and hash_match and columns_match}
    return result

def ensure_identical(comparison, label):
    mismatches = {k:v for k,v in comparison.items() if not v["identical"]}
    if mismatches: raise RuntimeError(f"{label} baseline comparison differed: {json.dumps(mismatches, ensure_ascii=False)}")


def metadata_graph_export():
    query = """query{workspaceOrError{... on Workspace{locationEntries{name loadStatus locationOrLoadError{... on RepositoryLocation{repositories{name assetNodes{assetKey{path} dependencyKeys{path} isMaterializable isObservable}}}}}}}}"""
    ws = gql(query)["workspaceOrError"]
    entries=[]
    for loc in ws.get("locationEntries", []):
        repo_data=loc.get("locationOrLoadError", {}).get("repositories", [])
        for repo in repo_data:
            for node in repo.get("assetNodes", []):
                key="/".join(node["assetKey"]["path"])
                deps=["/".join(d["path"]) for d in node.get("dependencyKeys", [])]
                entries.append({"asset_key":key,"dependencies":sorted(deps),"is_materializable":node.get("isMaterializable"),"is_observable":node.get("isObservable")})
    forbidden=[x["asset_key"] for x in entries if "spike" in x["asset_key"].lower() or "probe" in x["asset_key"].lower()]
    graph={"status":"passed" if not forbidden else "failed","generated_at_utc":utc(),"location_entries":entries,
           "asset_count":len(entries),"forbidden_spike_or_probe_assets":forbidden}
    save(RESULTS/"phase4_asset_graph.json",graph)
    if forbidden: raise RuntimeError(f"Spike/probe assets remain in Dagster graph: {forbidden}")
    return graph


def all_container_states():
    names=command(["docker","ps","-a","--filter",f"name={compose_env.compose_project_name()}","--format","{{.Names}}"], timeout=30)["stdout_tail"].splitlines()
    rows=[]
    for name in names:
        raw=command(["docker","inspect",name,"--format","{{json .State}}"],timeout=30)["stdout_tail"].strip()
        st=json.loads(raw)
        rows.append({"container":name,"status":st.get("Status"),"oom_killed":st.get("OOMKilled"),
                     "restart_count":st.get("RestartCount"),"exit_code":st.get("ExitCode")})
    return rows


def mem_bytes(value):
    m=re.match(r"\s*([0-9.]+)\s*([A-Za-z]+)",value)
    if not m: raise ValueError(f"unrecognized docker stats memory value {value!r}")
    n=float(m.group(1)); u=m.group(2).lower()
    mult={"b":1,"kib":1024,"mib":1024**2,"gib":1024**3,"kb":1000,"mb":1000**2,"gb":1000**3}
    if u not in mult: raise ValueError(f"unrecognized memory unit {u}")
    return int(n*mult[u])

class Sampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True); self.stop_flag=threading.Event(); self.rows=[]; self.errors=[]; self.partition=None
    def run(self):
        while not self.stop_flag.is_set():
            now=time.time()
            try:
                p=subprocess.run(["docker","stats","--no-stream","--format","{{json .}}"],capture_output=True,text=True,timeout=20,check=True)
                containers={}
                for line in p.stdout.splitlines():
                    if not line.strip(): continue
                    c=json.loads(line); usage=c.get("MemUsage","").split("/")[0].strip()
                    containers[c["Name"]]={"memory_bytes":mem_bytes(usage),"memory_text":usage}
                if not containers: raise RuntimeError("docker stats returned zero containers")
                sw=subprocess.run(["docker","exec",compose_env.container_name("seaweedfs"),"cat","/sys/fs/cgroup/memory.stat"],capture_output=True,text=True,timeout=10,check=True)
                stats={k:int(v) for k,v in (line.split() for line in sw.stdout.splitlines() if len(line.split())==2 and line.split()[1].isdigit())}
                for key in ("anon","file","active_file"):
                    if key not in stats: raise RuntimeError(f"SeaweedFS memory.stat missing {key}")
                self.rows.append({"timestamp_unix":now,"partition_key":self.partition,"containers":containers,
                                  "seaweedfs_memory_stat":{"anon_bytes":stats["anon"],"file_bytes":stats["file"],"active_file_bytes":stats["active_file"]}})
            except Exception as e:
                self.errors.append({"timestamp_unix":now,"error":f"{type(e).__name__}: {e}"})
            self.stop_flag.wait(2)
    def stop(self): self.stop_flag.set()


def summarize_memory(sampler, vm_bytes):
    if not sampler.rows: raise RuntimeError("FATAL: full-backfill memory sampler collected zero samples")
    names=sorted({n for r in sampler.rows for n in r["containers"]})
    peaks={}
    for n in names:
        vals=[r["containers"][n]["memory_bytes"] for r in sampler.rows if n in r["containers"]]
        peaks[n]={"peak_bytes":max(vals),"peak_mib":round(max(vals)/1024**2,2),"samples_present":len(vals)}
    sums=[sum(v["memory_bytes"] for v in r["containers"].values()) for r in sampler.rows]
    sw=[r["seaweedfs_memory_stat"] for r in sampler.rows]
    seaweed_trend={}
    for pk in [None]+PARTITIONS:
        vals=[r for r in sampler.rows if r["partition_key"]==pk]
        if vals:
            seaweed_trend[pk or "pre_partition"]={"samples":len(vals),
                "anon_first_bytes":vals[0]["seaweedfs_memory_stat"]["anon_bytes"],
                "anon_last_bytes":vals[-1]["seaweedfs_memory_stat"]["anon_bytes"],
                "anon_min_bytes":min(v["seaweedfs_memory_stat"]["anon_bytes"] for v in vals),
                "anon_max_bytes":max(v["seaweedfs_memory_stat"]["anon_bytes"] for v in vals),
                "file_peak_bytes":max(v["seaweedfs_memory_stat"]["file_bytes"] for v in vals),
                "active_file_peak_bytes":max(v["seaweedfs_memory_stat"]["active_file_bytes"] for v in vals)}
    return {"sample_interval_seconds":2,"sample_count":len(sampler.rows),"container_peaks":peaks,
            "sampling_complete":not sampler.errors,
            "seaweedfs_memory_stat_peak_bytes":{k:max(x[k] for x in sw) for k in ("anon_bytes","file_bytes","active_file_bytes")},
            "seaweedfs_anon_trend_by_partition":seaweed_trend,
            "max_simultaneous_sum_bytes":max(sums),"max_simultaneous_sum_mib":round(max(sums)/1024**2,2),
            "docker_vm_mem_total_bytes":vm_bytes,"whole_stack_inside_docker_vm":max(sums)<=vm_bytes,
            "sampling_errors":sampler.errors,"samples":sampler.rows}


def thrift_counts():
    code="from pyhive import hive; import json; c=hive.Connection(host='spark-thrift',port=10000,username='spark'); q=c.cursor(); q.execute('select count(1), count(distinct event_id) from phase1.bronze.taxi_trips_raw'); a=q.fetchone(); c.close(); print(json.dumps({'bronze_rows':a[0],'distinct_event_ids':a[1]}))"
    out=command(["docker","exec",CODE,"python","-c",code],timeout=120)["stdout_tail"].strip().splitlines()[-1]
    return json.loads(out)


def main():
    RESULTS.mkdir(exist_ok=True); LOGS.mkdir(exist_ok=True)
    resume_after_reset = "--resume-after-reset" in sys.argv
    baseline=json.loads((RESULTS/"phase4_baseline.json").read_text(encoding="utf-8-sig"))
    if baseline.get("status")!="passed": raise RuntimeError("phase4_baseline.json is not passed")
    vm_bytes=int(command(["docker","info","--format","{{.MemTotal}}"],timeout=30)["stdout_tail"].strip())
    if resume_after_reset:
        result=json.loads((RESULTS/"phase4_full_backfill.json").read_text(encoding="utf-8-sig"))
        result.setdefault("resume_attempts",[]).append({"at_utc":utc(),"action":"Resume after completed 4.5 reset; no additional table/topic/checkpoint reset"})
        result["status"]="running"; result.pop("error",None); result.pop("failed_at_utc",None)
        result["docker_vm_mem_total_bytes"]=vm_bytes; result["docker_vm_gib"]=round(vm_bytes/1024**3,3)
    else:
        result={"status":"running","started_at_utc":utc(),"task":"Phase 4.5a-d","docker_vm_mem_total_bytes":vm_bytes,
                "docker_vm_gib":round(vm_bytes/1024**3,3),"baseline_path":"results/phase4_baseline.json",
                "backfill_method":"Sequential Dagster API runs; selected because required reverse order with outliers in the middle must be deterministic.",
                "partition_order":PARTITIONS,"configured_replay_rate_events_per_second":float(os.getenv("DAGSTER_REPLAY_RATE_EVENTS_PER_SECOND","4000")),"resets":[]}
        release_path=RESULTS/"phase4_checkpoint_volume_release.json"
        if release_path.exists(): result["resets"].append({"action":"Dagster containers detached from checkpoint volume after earlier reset failure","result_path":"results/phase4_checkpoint_volume_release.json"})
    save(RESULTS/"phase4_full_backfill.json",result)
    try:
        if vm_bytes < int(9.5 * 1024**3):
            raise RuntimeError(f"Docker VM memory gate failed before reset: MemTotal={vm_bytes} bytes, required at least 9.5 GiB")
        if not resume_after_reset:
            log("Stopping bronze stream before explicitly authorized 4.5 clean-room reset")
            result["resets"].append({"action":"docker compose --profile ingest stop bronze-stream","at_utc":utc()})
            command(["docker","compose","--profile","ingest","stop","bronze-stream"],timeout=180,check=False)
            layer_reset=command(["powershell","-NoProfile","-File","scripts/run_spark_job.ps1","scripts/phase4_reset_layers.py","/workspace/results/phase4_layer_reset.json"],timeout=900)
            result["resets"].append({"action":"Spark PURGE of Phase 4 Bronze, silver, gold, and seed tables","exit_code":layer_reset["exit_code"],"result_path":"results/phase4_layer_reset.json","stdout_tail":layer_reset["stdout_tail"]})
            save(RESULTS/"phase4_full_backfill.json",result)
            # Reuse the verified 4.0c delete/wait/recreate/zero-offset reset procedures.
            sys.path.insert(0,str(ROOT/"scripts"))
            import phase4_full_month_reload as reload_helpers
            result["resets"].append({"action":"checkpoint volume reset started using phase4_full_month_reload.reset_checkpoint","at_utc":utc()}); save(RESULTS/"phase4_full_backfill.json",result)
            reload_helpers.reset_checkpoint(os.environ.copy())
            result["resets"].append({"action":"phase4_full_month_reload.reset_checkpoint: stop/remove Bronze stream, detach Dagster containers, remove checkpoint volume, recreate checkpoint-init and Dagster code/daemon","at_utc":utc()})
            save(RESULTS/"phase4_full_backfill.json",result)
            result["resets"].append({"action":"Kafka topic reset started using phase4_full_month_reload.reset_topic","at_utc":utc()}); save(RESULTS/"phase4_full_backfill.json",result)
            topic_reset=reload_helpers.reset_topic(os.environ.copy())
            result["resets"].append({"action":"phase4_full_month_reload.reset_topic: delete/wait-gone/recreate taxi.trips.raw with 3 partitions and verify all end offsets zero","result":topic_reset,"at_utc":utc()})
            if any(int(x)!=0 for x in topic_reset["verified_offsets"].values()): raise RuntimeError(f"Topic offsets not all zero: {topic_reset}")
            save(RESULTS/"phase4_full_backfill.json",result)
        else:
            log("Resuming after completed reset without repeating table, checkpoint, or topic resets")
        log("Reset complete; starting Bronze stream")
        command(["docker","compose","--profile","ingest","up","-d","bronze-stream"],timeout=300)
        seed_run=run_job("reference_seed_job",timeout=1800)
        ref_run=run_job("reference_data_job",timeout=1800)
        result["reference_data_materialization"]={"seed_run_id":seed_run["runId"],"seed_duration_seconds":seed_run["duration_seconds"],"seed_materializations":describe_materializations(seed_run),
            "dimension_run_id":ref_run["runId"],"dimension_duration_seconds":ref_run["duration_seconds"],"dimension_materializations":describe_materializations(ref_run),
            "note":"three dbt seed assets and four unpartitioned dimensions materialized in Dagster before any partition run"}
        result["backfill_started_at_utc"]=utc(); backfill_clock=time.monotonic(); save(RESULTS/"phase4_full_backfill.json",result)
        sampler=Sampler(); sampler.start(); partition_runs=[]
        try:
            for pk in PARTITIONS:
                sampler.partition=pk
                run=run_job("partition_pipeline_job",partition=pk,timeout=2400)
                partition_runs.append({"partition_key":pk,"run_id":run["runId"],"status":run["status"],
                                       "duration_seconds":run["duration_seconds"],"start_time":run["startTime"],"end_time":run["endTime"],
                                       "materializations":describe_materializations(run)})
                result["partition_runs"]=partition_runs
                save(RESULTS/"phase4_full_backfill.json",result)
            if len(partition_runs)!=32: raise RuntimeError(f"Expected 32 partition runs; observed {len(partition_runs)}")
            sampler.partition="unpartitioned_marts"
            marts=run_job("marts_job",timeout=1800)
            result["marts_run"]={"run_id":marts["runId"],"duration_seconds":marts["duration_seconds"],"materializations":describe_materializations(marts)}
            bronze_final=thrift_counts()
            actual=capture_baseline(RESULTS/"phase4_full_backfill_checksums.json")
            comp=compare(baseline,actual)
            result["baseline_comparison"]={"tables":comp,"all_identical":all(x["identical"] for x in comp.values()),"actual_result_path":"results/phase4_full_backfill_checksums.json"}
            result["final_layer_counts"]={"bronze":bronze_final,"comparison_tables":{name:actual["tables"][name]["row_count"] for name in TABLES}}
            result["backfill_elapsed_seconds_including_marts_and_final_checks"]=round(time.monotonic()-backfill_clock,3)
            ensure_identical(comp,"4.5a")
        finally:
            sampler.stop(); sampler.join(timeout=40)
            result["memory_metrics"]=summarize_memory(sampler,vm_bytes)
            save(RESULTS/"phase4_full_backfill.json",result)
        memory=result["memory_metrics"]
        result["backfill_finished_at_utc"]=utc()
        result["partition_duration_seconds"]={"minimum":min(x["duration_seconds"] for x in partition_runs),"maximum":max(x["duration_seconds"] for x in partition_runs),
                                               "mean":round(sum(x["duration_seconds"] for x in partition_runs)/len(partition_runs),3)}
        result["backfill_wall_seconds"]=(float(partition_runs[-1]["end_time"])-float(partition_runs[0]["start_time"]))
        result["container_exit_states_after_4_5a"]=all_container_states()
        result["whole_stack_oom_free"]=not any(x["oom_killed"] for x in result["container_exit_states_after_4_5a"])
        result["whole_stack_restart_counts"]={x["container"]:x["restart_count"] for x in result["container_exit_states_after_4_5a"]}
        result["status"]="passed"; save(RESULTS/"phase4_full_backfill.json",result)
        log("4.5a passed identical baseline comparison; starting idempotency experiments")

        pk="2024-01-15"
        before=capture_baseline(RESULTS/"phase4_partition_rerun_before.json")
        reruns=[]
        for n in (1,2):
            r=run_job("partition_pipeline_job",partition=pk,timeout=2400)
            snapshot=capture_baseline(RESULTS/f"phase4_partition_rerun_after_{n}.json")
            reruns.append({"attempt":n,"run_id":r["runId"],"duration_seconds":r["duration_seconds"],"comparison_to_before":compare(before,snapshot,["silver_trips","silver_trips_quarantine","fact_trips"])})
            ensure_identical(reruns[-1]["comparison_to_before"],f"4.5b rerun {n}")
        b={"status":"passed","partition_key":pk,"runs":reruns,"before_result_path":"results/phase4_partition_rerun_before.json","after_result_paths":["results/phase4_partition_rerun_after_1.json","results/phase4_partition_rerun_after_2.json"]}
        save(RESULTS/"phase4_partition_rerun.json",b)

        before_c=capture_baseline(RESULTS/"phase4_partition_replay_dupes_before.json")
        bronze_before=thrift_counts()
        prod=command(["docker","exec",CODE,"python","-m","producer","--file","/data/raw/yellow_tripdata_2024-01.parquet","--rate",str(result["configured_replay_rate_events_per_second"]),"--event-date",pk],timeout=600)
        producer_json=None
        for i,ch in enumerate(prod["stdout_tail"]):
            if ch=="{":
                try:
                    val,_=json.JSONDecoder().raw_decode(prod["stdout_tail"][i:])
                    if "rows_sent" in val: producer_json=val; break
                except Exception: pass
        if not producer_json: raise RuntimeError(f"Duplicate producer returned no result JSON: {prod}")
        expected=2964624 # overwritten from partition manifest below
        counts=json.loads((RESULTS/"phase4_partition_counts.json").read_text(encoding="utf-8-sig"))["partition_counts"]
        expected=int(counts[pk])
        deadline=time.monotonic()+600; bronze_after=None
        while time.monotonic()<deadline:
            time.sleep(10); bronze_after=thrift_counts()
            if bronze_after["bronze_rows"]>=bronze_before["bronze_rows"]+expected: break
        if bronze_after["bronze_rows"]<bronze_before["bronze_rows"]+expected:
            raise RuntimeError(f"Bronze did not ingest duplicate replay: before={bronze_before}, after={bronze_after}, expected_added={expected}")
        dbt_run=run_job("dbt_partition_job",partition=pk,timeout=2400)
        after_c=capture_baseline(RESULTS/"phase4_partition_replay_dupes_after.json")
        cc=compare(before_c,after_c,["silver_trips","silver_trips_quarantine","fact_trips"])
        ensure_identical(cc,"4.5c duplicate replay")
        c={"status":"passed","partition_key":pk,"producer_replay":producer_json,"bronze_before":bronze_before,"bronze_after_duplicate_replay":bronze_after,
           "dbt_only_run_id":dbt_run["runId"],"comparison":cc,"before_result_path":"results/phase4_partition_replay_dupes_before.json","after_result_path":"results/phase4_partition_replay_dupes_after.json"}
        save(RESULTS/"phase4_partition_replay_dupes.json",c)

        hook_pk="2024-01-16"
        injected=run_job("partition_pipeline_job",partition=hook_pk,tags={"dagster/test_fail_once_partition":hook_pk},timeout=2400)
        rerun=run_job("partition_pipeline_job",partition=hook_pk,timeout=2400)
        final=capture_baseline(RESULTS/"phase4_induced_failure_checksums.json")
        dc=compare(baseline,final)
        ensure_identical(dc,"4.5d induced failure final state")
        d={"status":"passed","partition_key":hook_pk,"failure_hook":"dagster/test_fail_once_partition; raises PHASE4_TEST_HOOK once at dbt asset start and retries via configured Dagster RetryPolicy","retry_policy":"RetryPolicy(max_retries=2, delay=5)",
           "injected_run_id":injected["runId"],"injected_run_status":injected["status"],"injected_run_step_stats":injected.get("stepStats"),"injected_run_failure_events":injected.get("failure_events"),"injected_run_retry_events":injected.get("retry_events"),
           "rerun_failed_partition_run_id":rerun["runId"],"rerun_failed_partition_status":rerun["status"],"final_comparison":{"tables":dc,"all_identical":all(x["identical"] for x in dc.values())},"final_result_path":"results/phase4_induced_failure_checksums.json"}
        save(RESULTS/"phase4_induced_failure.json",d)
        if not memory["whole_stack_inside_docker_vm"]: raise RuntimeError("Measured simultaneous container memory exceeded Docker VM MemTotal")
        if not result["whole_stack_oom_free"]: raise RuntimeError("At least one container reported OOMKilled after 4.5a")
        graph=metadata_graph_export()
        metadata={"status":"passed","generated_at_utc":utc(),"source_runs":[]}
        for item in partition_runs:
            metadata["source_runs"].append({"partition_key":item["partition_key"],"run_id":item["run_id"],"duration_seconds":item["duration_seconds"],"materializations":item["materializations"]})
        for label,run in (("reference_seeds",seed_run),("reference_data",ref_run),("marts",marts)):
            metadata["source_runs"].append({"label":label,"run_id":run["runId"],"duration_seconds":run["duration_seconds"],"materializations":describe_materializations(run)})
        save(RESULTS/"phase4_partition_metadata.json",metadata)
        result["asset_graph_path"]="results/phase4_asset_graph.json"; result["partition_metadata_path"]="results/phase4_partition_metadata.json"
        result["finished_at_utc"]=utc(); save(RESULTS/"phase4_full_backfill.json",result)
        log("Phase 4.5a-d and 4.6 exports completed")
    except Exception as exc:
        result["status"]="failed"; result["error"]=f"{type(exc).__name__}: {exc}"; result["failed_at_utc"]=utc()
        save(RESULTS/"phase4_full_backfill.json",result)
        log(result["error"])
        raise

if __name__=="__main__": main()
