"""Resumable, batch-oriented Dagster partition replay runner for Phase 4.

Public export note: generated result/progress files are not bundled; see docs/PUBLISHING_NOTES.md."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))
import compose_env  # noqa: E402

RESULTS = ROOT / "results"
STATE = RESULTS / "phase4_runner_state.json"
MEMORY = RESULTS / "phase4_backfill_memory.jsonl"
GQL = "http://localhost:3000/graphql"
EXPECTED_SERVICES = compose_env.required_container_names()
ORDER = [f"2024-01-{d:02d}" for d in range(31, 15, -1)] + ["outliers"] + [
    f"2024-01-{d:02d}" for d in range(15, 0, -1)
]
BATCHES = {
    1: ORDER[:8], 2: ORDER[8:16], 3: ORDER[16:24], 4: ORDER[24:32],
}


def utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def sampler_wait_seconds(next_sample_at: float, now: float) -> float:
    """Wait only until the next fixed two-second sample deadline."""
    return max(0.0, next_sample_at - now)


def save(path: Path, value: dict) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def command(args: list[str], *, timeout: int = 120, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if check and proc.returncode:
        raise RuntimeError(f"Command failed ({proc.returncode}): {args}\n{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}")
    return proc


def gql(query: str, variables: dict | None = None) -> dict:
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    req = urllib.request.Request(GQL, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as response:
        result = json.loads(response.read())
    if result.get("errors"):
        raise RuntimeError(f"Dagster GraphQL error: {result['errors']}")
    return result["data"]


def run_info(run_id: str) -> dict:
    query = """query($id:ID!){runOrError(runId:$id){__typename ... on Run{runId status startTime endTime stepStats{stepKey status} assetMaterializations{assetKey{path} partition metadataEntries{label __typename ... on IntMetadataEntry{intValue} ... on FloatMetadataEntry{floatValue} ... on TextMetadataEntry{text} ... on BoolMetadataEntry{boolValue}}} eventConnection{events{__typename ... on AssetCheckEvaluationEvent{evaluation{checkName success severity metadataEntries{label __typename ... on IntMetadataEntry{intValue} ... on FloatMetadataEntry{floatValue} ... on TextMetadataEntry{text} ... on BoolMetadataEntry{boolValue}}}}}}}}}"""
    return gql(query, {"id": run_id})["runOrError"]


def check_results(run: dict) -> list[dict]:
    latest = {}
    for event in run.get("eventConnection", {}).get("events", []):
        if event.get("__typename") != "AssetCheckEvaluationEvent":
            continue
        evaluation = event.get("evaluation") or {}
        latest[evaluation.get("checkName")] = {"name": evaluation.get("checkName"),
                                                "passed": evaluation.get("success"),
                                                "severity": evaluation.get("severity")}
    return sorted(latest.values(), key=lambda item: str(item["name"]))


def materialization_metadata(run: dict) -> tuple[list[dict], int | None]:
    rows = []
    published = None
    for materialization in run.get("assetMaterializations", []):
        metadata = {}
        for entry in materialization.get("metadataEntries", []):
            value = next((entry[k] for k in ("intValue", "floatValue", "text", "boolValue") if entry.get(k) is not None), None)
            metadata[entry["label"]] = value
        rows.append({"asset_key": "/".join(materialization["assetKey"]["path"]),
                     "partition": materialization.get("partition"), "metadata": metadata})
        if materialization["assetKey"]["path"] == ["bronze", "taxi_trips_raw"]:
            published = metadata.get("rows_published")
    return rows, published


def verified_done(state: dict) -> set[str]:
    done = set()
    for key, entry in state.get("partitions", {}).items():
        if entry.get("status") != "SUCCESS" or not entry.get("run_id"):
            continue
        run = run_info(entry["run_id"])
        checks = check_results(run)
        if run.get("status") == "SUCCESS" and checks and all(c.get("passed") is True for c in checks):
            done.add(key)
    return done


def should_run_marts(state: dict, done_partitions: set[str], skip_marts: bool) -> bool:
    """Run the final marts job once, only after all 32 partitions verify done."""
    if skip_marts or not set(ORDER).issubset(done_partitions):
        return False
    previous = state.get("marts")
    return not (previous and previous.get("status") == "SUCCESS" and previous.get("run_id"))


def preflight() -> int:
    version = command(["docker", "version", "--format", "{{.Server.Version}}"], check=False)
    if version.returncode or not version.stdout.strip():
        raise RuntimeError("Docker Server is unavailable; start Docker Desktop and retry.")
    total = int(command(["docker", "info", "--format", "{{.MemTotal}}"]).stdout.strip())
    if total < int(9 * 1024**3):
        raise RuntimeError(f"Docker MemTotal {total} bytes is below 9.0 GiB.")
    containers = command(["docker", "ps", "--format", "{{.Names}} {{.Status}} "]).stdout.splitlines()
    running = {line.split(" ", 1)[0] for line in containers if " Up " in line}
    missing = sorted(EXPECTED_SERVICES - running)
    if missing:
        raise RuntimeError(f"Required containers are not running: {missing}")
    ws = gql("""query{workspaceOrError{... on Workspace{locationEntries{name loadStatus locationOrLoadError{__typename ... on PythonError{message}}}}}}""")
    entries = ws["workspaceOrError"]["locationEntries"]
    loc = next((item for item in entries if item["name"] == "taxi_pipeline"), None)
    if not loc or loc["loadStatus"] != "LOADED" or loc["locationOrLoadError"]["__typename"] != "RepositoryLocation":
        raise RuntimeError(f"Dagster repository is not LOADED: {loc}")
    active = gql("""query{runsOrError(filter:{statuses:[QUEUED,STARTED]},limit:100){__typename ... on Runs{count results{runId status pipelineName}}}}""")["runsOrError"]
    if active.get("count"):
        raise RuntimeError(f"Queued/started Dagster runs must be resolved first: {active['results']}")
    coordinator = (ROOT / "dagster/dagster.yaml").read_text(encoding="utf-8")
    if "max_concurrent_runs: 1" not in coordinator:
        raise RuntimeError("dagster/dagster.yaml does not set max_concurrent_runs: 1")
    return total


def configured_replay_rate() -> float:
    dagster_container = compose_env.resolve_container_id("dagster-code")
    env_text = command(["docker", "inspect", dagster_container, "--format",
                        "{{range .Config.Env}}{{println .}}{{end}}"])
    for line in env_text.stdout.splitlines():
        if line.startswith("DAGSTER_REPLAY_RATE_EVENTS_PER_SECOND="):
            return float(line.split("=", 1)[1])
    return 4000.0


def bronze_count() -> int:
    code = "from pyhive import hive; c=hive.Connection(host='spark-thrift',port=10000,username='spark'); q=c.cursor(); q.execute('select count(distinct event_id) from phase1.bronze.taxi_trips_raw'); print(q.fetchone()[0]); c.close()"
    proc = command(["docker", "compose", "exec", "-T", "dagster-code", "python", "-c", code], timeout=120)
    return int(proc.stdout.strip().splitlines()[-1])


def fresh_reset(confirm_reset: bool, state: dict) -> None:
    count = bronze_count()
    if count and not confirm_reset:
        raise RuntimeError(f"--fresh refused: Bronze has {count} distinct event IDs; add --confirm-reset to authorize reset.")
    def record(action: dict) -> None:
        state.setdefault("resets", []).append(action)
        save(STATE, state)

    record({"action": "--fresh authorized; pre-reset bronze distinct event IDs", "bronze_distinct_event_ids": count, "at_utc": utc()})
    command(["docker", "compose", "--profile", "ingest", "stop", "bronze-stream"], timeout=180, check=False)
    record({"action": "stop bronze-stream", "at_utc": utc()})
    state["partitions"] = {}
    state["batches"] = []
    state["fresh_reset_started_at_utc"] = utc()
    save(STATE, state)
    record({"action": "Phase 4 table reset started", "at_utc": utc()})
    command(["powershell", "-NoProfile", "-File", "scripts/run_spark_job.ps1", "scripts/phase4_reset_layers.py", "/workspace/results/phase4_layer_reset.json"], timeout=900)
    record({"action": "reset Phase 4 tables via phase4_reset_layers.py", "result": "results/phase4_layer_reset.json", "at_utc": utc()})
    sys.path.insert(0, str(ROOT / "scripts"))
    import phase4_full_month_reload as reload_helpers
    record({"action": "checkpoint volume reset started", "at_utc": utc()})
    reload_helpers.reset_checkpoint(os.environ.copy())
    record({"action": "reset checkpoint volume via phase4_full_month_reload.reset_checkpoint", "at_utc": utc()})
    record({"action": "Kafka topic reset started", "at_utc": utc()})
    topic = reload_helpers.reset_topic(os.environ.copy())
    record({"action": "reset Kafka topic via phase4_full_month_reload.reset_topic", "result": topic, "at_utc": utc()})
    command(["docker", "compose", "--profile", "base", "--profile", "ingest", "--profile", "orchestrate", "up", "-d"], timeout=600)
    for job in ("reference_seed_job", "reference_data_job"):
        run = launch_job(job)
        record({"action": f"materialize unpartitioned assets via {job}", "run_id": run["run_id"],
                "status": run["status"], "duration_seconds": run["duration_seconds"], "at_utc": utc()})
        if run["status"] != "SUCCESS":
            raise RuntimeError(f"Fresh reset reference materialization failed: job={job} run_id={run['run_id']}")


class Sampler(threading.Thread):
    def __init__(self, partition: str):
        super().__init__(daemon=True)
        self.partition = partition
        self.stop_event = threading.Event()
        self.samples = 0
        self.errors: list[str] = []

    def run(self) -> None:
        next_sample_at = time.monotonic()
        while not self.stop_event.is_set():
            now = time.time()
            try:
                stats = command(["docker", "stats", "--no-stream", "--format", "{{json .}}"], timeout=20)
                containers = {}
                for line in stats.stdout.splitlines():
                    if line.strip():
                        row = json.loads(line)
                        containers[row["Name"]] = {"memory_usage": row.get("MemUsage"), "cpu_percent": row.get("CPUPerc")}
                if not containers:
                    raise RuntimeError("docker stats returned zero containers")
                sw = command(["docker", "compose", "exec", "-T", "seaweedfs", "cat", "/sys/fs/cgroup/memory.stat"], timeout=10)
                mem = {k: int(v) for k, v in (line.split() for line in sw.stdout.splitlines() if len(line.split()) == 2 and line.split()[1].isdigit())}
                sample = {"timestamp_unix": now, "partition": self.partition, "containers": containers,
                          "seaweedfs_memory_stat": {k: mem[k] for k in ("anon", "file", "active_file")}}
                with MEMORY.open("a", encoding="utf-8") as stream:
                    stream.write(json.dumps(sample) + "\n")
                self.samples += 1
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
            next_sample_at += 2.0
            self.stop_event.wait(sampler_wait_seconds(next_sample_at, time.monotonic()))

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=10)
        if not self.samples:
            raise RuntimeError("FATAL: batch memory sampler collected zero samples")
        if self.errors:
            raise RuntimeError(f"Memory sampler recorded errors: {self.errors[:3]}")


def launch_job(job: str, partition: str | None = None) -> dict:
    mutation = """mutation($p:ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId status}} ... on PythonError{message stack} ... on RunConfigValidationInvalid{errors{message}}}}"""
    selector = {"repositoryLocationName": "taxi_pipeline", "repositoryName": "__repository__", "jobName": job}
    tags = ([{"key": "dagster/partition", "value": partition}] if partition else [])
    variables = {"p": {"selector": selector, "executionMetadata": {"tags": tags}}}
    launched = gql(mutation, variables)["launchRun"]
    if launched["__typename"] != "LaunchRunSuccess":
        raise RuntimeError(f"Dagster launch failed for {job} partition={partition}: {launched}")
    run_id = launched["run"]["runId"]
    started = time.monotonic()
    while True:
        status = run_info(run_id)
        if status.get("status") in ("SUCCESS", "FAILURE", "CANCELED"):
            break
        if time.monotonic() - started > 7200:
            raise TimeoutError(f"Dagster run {run_id} timed out for {job} partition={partition}")
        time.sleep(5)
    duration = round(time.monotonic() - started, 3)
    checks = check_results(status)
    return {"job": job, "partition": partition, "run_id": run_id, "status": status.get("status"),
            "duration_seconds": duration, "checks": checks,
            "all_checks_passed": bool(checks) and all(item.get("passed") is True for item in checks),
            "step_stats": status.get("stepStats", [])}


def launch_partition(partition: str) -> dict:
    return launch_job("partition_pipeline_job", partition)


def partition_counts(partition: str) -> dict:
    code = f"""from pyhive import hive
c=hive.Connection(host='spark-thrift',port=10000,username='spark'); q=c.cursor()
pk='{partition}'
if pk=='outliers':
 f=\"(to_date(pickup_datetime)<date '2024-01-01' or to_date(pickup_datetime)>date '2024-01-31' or pickup_datetime is null)\"
 bf=\"(to_date(event_time)<date '2024-01-01' or to_date(event_time)>date '2024-01-31' or event_time is null)\"
else:
 f=f\"to_date(pickup_datetime)=date '{{pk}}'\"; bf=f\"to_date(event_time)=date '{{pk}}'\"
out={{}}
for name,sql in [('bronze_distinct_event_ids',f'select count(distinct event_id) from phase1.bronze.taxi_trips_raw where {{bf}}'),('silver_rows',f'select count(*) from phase1.silver.silver_trips where {{f}}'),('quarantine_rows',f'select count(*) from phase1.silver.silver_trips_quarantine where {{f}}')]:
 try: q.execute(sql); out[name]=int(q.fetchone()[0])
 except Exception as e: out[name]=None; out[name+'_error']=str(e)
print(__import__('json').dumps(out)); c.close()"""
    proc = command(["docker", "compose", "exec", "-T", "dagster-code", "python", "-c", code], timeout=300)
    return json.loads(proc.stdout.strip().splitlines()[-1])


def print_summary(state: dict, failed: str | None = None, next_cmd: str = "") -> None:
    partitions = state.get("partitions", {})
    good = sorted(k for k, v in partitions.items() if v.get("status") == "SUCCESS" and v.get("all_checks_passed"))
    durations = [v["duration_seconds"] for v in partitions.values() if v.get("duration_seconds") is not None]
    lines = ["Phase 4 resumable backfill batch summary", f"Done: {len(good)} of 32 partitions",
             f"This batch: {state.get('last_batch', 'not recorded')}", f"Failed partition: {failed or 'none'}",
             f"Durations recorded: {len(durations)}", f"Duration range (s): {min(durations) if durations else 'n/a'}..{max(durations) if durations else 'n/a'}",
             f"Latest batch file: {state.get('last_batch_file', 'n/a')}", f"State file: {STATE.relative_to(ROOT)}",
             f"Memory samples: {state.get('last_batch_memory_samples', 0)}", f"Next command: {next_cmd or 'none'}"]
    print("\n".join(lines))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=int, choices=(1, 2, 3, 4))
    parser.add_argument("--only", help="run only this single partition key (e.g. 2024-01-15 or outliers)")
    parser.add_argument("--state-file", help="override runner state JSON path (default: results/phase4_runner_state.json)")
    parser.add_argument("--max-partitions", type=int)
    parser.add_argument("--fresh", action="store_true")
    parser.add_argument("--confirm-reset", action="store_true")
    parser.add_argument("--summary", action="store_true")
    parser.add_argument("--skip-marts", action="store_true", help="do not run the final marts job after all partitions are done")
    args = parser.parse_args()
    global STATE
    if args.state_file:
        state_candidate = Path(args.state_file)
        STATE = state_candidate if state_candidate.is_absolute() else (ROOT / state_candidate)
    state = json.loads(STATE.read_text(encoding="utf-8")) if STATE.exists() else {"partitions": {}, "batches": [], "resets": []}
    if args.summary:
        print_summary(state)
        return 0
    if args.only is not None and args.batch is not None:
        parser.error("Use either --only or --batch, not both")
    if args.only is not None and args.only not in ORDER:
        parser.error(f"Unknown partition key: {args.only!r}")
    if args.batch is None and args.only is None:
        parser.error("--batch N or --only PARTITION is required unless --summary is used")
    if args.max_partitions is not None and args.max_partitions < 1:
        parser.error("--max-partitions must be at least 1")
    try:
        vm_total = preflight()
        state["docker_mem_total_bytes"] = vm_total
        state["replay_rate_events_per_second"] = configured_replay_rate()
        state["last_preflight_at_utc"] = utc()
        if args.fresh:
            fresh_reset(args.confirm_reset, state)
        targets = [args.only] if args.only is not None else BATCHES[args.batch][:args.max_partitions]
        batch_label = f"only-{args.only}" if args.only is not None else args.batch
        done = verified_done(state)
        pending = [partition for partition in targets if partition not in done]
        batch_started = utc()
        sampler = Sampler(pending[0] if pending else f"batch-{batch_label}")
        sampler.start()
        batch_result = {"batch": batch_label, "status": "running", "started_at_utc": batch_started,
                        "partitions": [], "requested_partitions": targets, "vm_mem_total_bytes": vm_total}
        failed = None
        for partition in targets:
            if partition in done:
                print(f"SKIP {partition}: successful Dagster run and checks already recorded", flush=True)
                batch_result["partitions"].append({**state["partitions"][partition], "skipped": True})
                continue
            sampler.partition = partition
            before = time.monotonic()
            try:
                run = launch_partition(partition)
                counts = partition_counts(partition)
                detail = run_info(run["run_id"])
                assets, rows_published = materialization_metadata(detail)
                item = {**run, **counts, "wall_duration_seconds": round(time.monotonic() - before, 3),
                        "rows_published": rows_published, "asset_metadata": assets}
                item["check_results"] = run["checks"]
                state["partitions"][partition] = item
                save(STATE, state)
                batch_result["partitions"].append(item)
                if run["status"] != "SUCCESS" or not run["all_checks_passed"]:
                    failed = partition
                    item["failure"] = "Dagster run failed or one or more asset checks did not pass."
                    batch_result["status"] = "failed"
                    save(STATE, state)
                    print(f"FAIL {partition}: run {run['run_id']} status={run['status']} checks_passed={run['all_checks_passed']}", flush=True)
                    break
                print(f"DONE {partition}: {item['duration_seconds']}s; checks={len(run['checks'])} passed", flush=True)
            except Exception as exc:
                failed = partition
                item = {"partition": partition, "status": "ERROR", "duration_seconds": round(time.monotonic() - before, 3),
                        "failure": f"{type(exc).__name__}: {exc}"}
                state["partitions"][partition] = item
                save(STATE, state)
                batch_result["partitions"].append(item)
                batch_result["status"] = "failed"
                print(f"FAIL {partition}: {item['failure']}", flush=True)
                break
        sampler_error = None
        try:
            sampler.stop()
        except Exception as exc:
            sampler_error = f"{type(exc).__name__}: {exc}"
            batch_result["status"] = "failed"
            batch_result["sampler_failure"] = sampler_error
        batch_result["finished_at_utc"] = utc()
        batch_result["memory_samples"] = sampler.samples
        batch_result["memory_sampler_errors"] = sampler.errors
        if batch_result["status"] == "running":
            batch_result["status"] = "passed"
        if batch_result["status"] == "passed" and should_run_marts(state, verified_done(state), args.skip_marts):
            print("MARTS: starting final marts job", flush=True)
            marts_before = time.monotonic()
            try:
                marts_run = launch_job("marts_job")
                state["marts"] = {**marts_run, "duration_seconds": round(time.monotonic() - marts_before, 3),
                                  "recorded_at_utc": utc()}
                batch_result["marts"] = state["marts"]
                if marts_run["status"] != "SUCCESS":
                    batch_result["status"] = "failed"
                    batch_result["marts_failure"] = f"marts job ended with {marts_run['status']}"
                else:
                    print(f"MARTS DONE: run {marts_run['run_id']} in {state['marts']['duration_seconds']}s", flush=True)
                save(STATE, state)
            except Exception as exc:
                state["marts"] = {"status": "ERROR", "error": f"{type(exc).__name__}: {exc}", "recorded_at_utc": utc()}
                batch_result["marts"] = state["marts"]
                batch_result["status"] = "failed"
                save(STATE, state)
                print(f"MARTS FAIL: {state['marts']['error']}", flush=True)
        batch_path = RESULTS / (f"phase4_backfill_only_{args.only}.json" if args.only is not None else f"phase4_backfill_batch_{args.batch}.json")
        save(batch_path, batch_result)
        state["batches"].append({"batch": batch_label, "status": batch_result["status"],
                                  "result": str(batch_path.relative_to(ROOT)),
                                  "started_at_utc": batch_started,
                                  "finished_at_utc": batch_result["finished_at_utc"],
                                  "partitions": batch_result["partitions"],
                                  "memory_samples": sampler.samples})
        state["last_batch"] = batch_label
        state["last_batch_file"] = str(batch_path.relative_to(ROOT))
        state["last_batch_memory_samples"] = sampler.samples
        save(STATE, state)
        if sampler_error:
            print(f"FAIL memory sampler: {sampler_error}", flush=True)
        if args.only is not None:
            next_cmd = f"python scripts/quickstart.py verify"
        elif failed or sampler_error or args.max_partitions is not None:
            next_cmd = f"python scripts/phase4_backfill_runner.py --batch {args.batch}"
        else:
            next_cmd = f"python scripts/phase4_backfill_runner.py --batch {args.batch + 1}" if args.batch < 4 else "python scripts/phase4_backfill_runner.py --summary"
        print_summary(state, failed, next_cmd)
        return 1 if failed or sampler_error or batch_result["status"] == "failed" else 0
    except Exception as exc:
        print(f"STOP: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
