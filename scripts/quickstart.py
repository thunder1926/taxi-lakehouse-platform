"""Guided local quickstart CLI for the taxi lakehouse platform."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import compose_env  # noqa: E402

DAGSTER_URL = "http://localhost:3000"
DAGSTER_GQL = f"{DAGSTER_URL}/graphql"
DEFAULT_PARTITION = "2024-01-15"
DATA_FILES = ("yellow_tripdata_2024-01.parquet", "taxi_zone_lookup.csv")
MEM_PASS_GIB = 9.0
MEM_WARN_GIB = 7.0
PROJECT_VOLUMES = (
    "kafka-data",
    "seaweed-data",
    "seaweed-config",
    "catalog-data",
    "bronze-checkpoints",
    "dagster-storage",
)


def memory_status(mem_total_bytes: int) -> tuple[str, float]:
    """Classify Docker VM memory: pass >= 9 GiB, warn [7, 9) GiB, fail < 7 GiB."""
    gib = mem_total_bytes / (1024**3)
    if gib >= MEM_PASS_GIB:
        return "pass", round(gib, 2)
    if gib >= MEM_WARN_GIB:
        return "warn", round(gib, 2)
    return "fail", round(gib, 2)


def parse_published_ports(compose_config: dict) -> list[dict[str, object]]:
    """Extract unique published host ports from `docker compose config --format json` output."""
    seen: set[int] = set()
    ports: list[dict[str, object]] = []
    for svc_name, svc in sorted((compose_config.get("services") or {}).items()):
        for entry in svc.get("ports") or []:
            published = entry.get("published") if isinstance(entry, dict) else None
            if published is None:
                continue
            port = int(published)
            if port not in seen:
                seen.add(port)
                ports.append({"service": svc_name, "port": port, "protocol": entry.get("protocol", "tcp")})
    return sorted(ports, key=lambda item: int(item["port"]))


def is_port_free(port: int, host: str = "127.0.0.1") -> bool:
    """Return True if nothing is currently accepting connections on the host TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.3)
        return sock.connect_ex((host, port)) != 0


def find_port_holder(
    port: int,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> str:
    """Best-effort lookup of the container or process holding a busy host port."""
    try:
        proc = runner(
            ["docker", "ps", "--format", "{{.Names}}\t{{.Ports}}"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if proc.returncode == 0:
            needle = f":{port}->"
            for line in proc.stdout.splitlines():
                if needle in line:
                    return f"container {line.split(chr(9), 1)[0]}"
    except Exception:
        pass
    if os.name == "nt":
        try:
            proc = runner(
                [
                    "powershell", "-NoProfile", "-Command",
                    f"(Get-NetTCPConnection -LocalPort {port} -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1).OwningProcess",
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            pid = proc.stdout.strip()
            if pid.isdigit():
                p2 = runner(
                    ["powershell", "-NoProfile", "-Command", f"(Get-Process -Id {pid} -ErrorAction SilentlyContinue).ProcessName"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                pname = p2.stdout.strip() or "unknown"
                return f"PID {pid} ({pname})"
        except Exception:
            pass
    return "unknown process/container"


def expected_partition_count(partition: str, counts_path: Path | None = None) -> int:
    """Read expected row count for a partition from results/phase4_partition_counts.json."""
    path = counts_path or (ROOT / "results" / "phase4_partition_counts.json")
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    counts = data.get("partition_counts") or {}
    if partition not in counts:
        raise KeyError(f"Partition {partition!r} not found in {path}")
    return int(counts[partition])


def evaluate_verify(
    *,
    partition: str,
    expected_rows: int,
    bronze_distinct: int | None,
    silver_rows: int | None,
    quarantine_rows: int | None,
    checks_passed: bool,
    checks_total: int,
) -> tuple[bool, list[tuple[str, str, str, str]]]:
    """Compute observed-vs-expected verification rows and overall pass/fail."""
    sum_sq = (silver_rows + quarantine_rows) if (silver_rows is not None and quarantine_rows is not None) else None
    rows = [
        (
            f"bronze_distinct_event_ids ({partition})",
            str(bronze_distinct),
            str(expected_rows),
            "PASS" if bronze_distinct == expected_rows else "FAIL",
        ),
        (
            f"silver + quarantine ({partition})",
            str(sum_sq),
            str(bronze_distinct),
            "PASS" if (sum_sq is not None and bronze_distinct is not None and sum_sq == bronze_distinct) else "FAIL",
        ),
        (
            f"silver_rows ({partition})",
            str(silver_rows),
            "non-negative",
            "PASS" if (silver_rows is not None and silver_rows >= 0) else "FAIL",
        ),
        (
            f"quarantine_rows ({partition})",
            str(quarantine_rows),
            "non-negative",
            "PASS" if (quarantine_rows is not None and quarantine_rows >= 0) else "FAIL",
        ),
        (
            f"dagster_asset_checks ({partition})",
            f"{'all passed' if checks_passed else 'failed'} ({checks_total} checks)",
            "all passed",
            "PASS" if (checks_passed and checks_total > 0) else "FAIL",
        ),
    ]
    return all(r[3] == "PASS" for r in rows), rows


def build_up_commands() -> list[list[str]]:
    return [
        ["docker", "compose", "--profile", "ingest", "--profile", "orchestrate", "up", "-d", "--build"],
    ]


def build_demo_commands(partition: str = DEFAULT_PARTITION) -> list[list[str]]:
    return [
        [
            sys.executable,
            "scripts/phase4_backfill_runner.py",
            "--state-file",
            "results/.quickstart_runner_state.json",
            "--only",
            partition,
        ],
    ]


def build_down_commands(*, delete_volumes: bool = False) -> list[list[str]]:
    cmds = [
        ["docker", "compose", "--profile", "ingest", "--profile", "orchestrate", "down"],
    ]
    if delete_volumes:
        project = compose_env.compose_project_name()
        vols = [f"{project}_{v}" for v in PROJECT_VOLUMES]
        cmds.append(["docker", "volume", "rm", *vols])
    return cmds


def _gql(query: str, variables: dict | None = None, timeout: int = 20) -> dict:
    body = json.dumps({"query": query, "variables": variables or {}}).encode("utf-8")
    req = urllib.request.Request(DAGSTER_GQL, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read())
    if payload.get("errors"):
        raise RuntimeError(f"Dagster GraphQL error: {payload['errors']}")
    return payload["data"]


def _run_cmd(cmd: list[str], *, dry_run: bool, check: bool = True, timeout: int = 600) -> int:
    print(f"$ {' '.join(cmd)}", flush=True)
    if dry_run:
        return 0
    proc = subprocess.run(cmd, cwd=ROOT, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(f"Command failed (exit {proc.returncode}): {' '.join(cmd)}")
    return proc.returncode


def cmd_check(args: argparse.Namespace) -> int:
    print("[check] Checking Docker, VM memory, Compose ports, and TLC data files...", flush=True)
    if args.dry_run:
        for cmd in (
            ["docker", "version", "--format", "{{.Server.Version}}"],
            ["docker", "info", "--format", "{{.MemTotal}}"],
            ["docker", "compose", "--env-file", ".env.example", "config", "--format", "json"],
        ):
            print(f"$ {' '.join(cmd)}")
        print("[check] Dry-run complete.")
        return 0

    failed = False
    # 1. Docker Server
    ver = subprocess.run(
        ["docker", "version", "--format", "{{.Server.Version}}"],
        cwd=ROOT, capture_output=True, text=True, timeout=15,
    )
    if ver.returncode != 0 or not ver.stdout.strip():
        print("[FAIL] Docker Server is not reachable. Start Docker Desktop and retry.")
        return 1
    print(f"[PASS] Docker Server reachable (version {ver.stdout.strip()})")

    # 2. Docker VM memory
    mem_proc = subprocess.run(
        ["docker", "info", "--format", "{{.MemTotal}}"],
        cwd=ROOT, capture_output=True, text=True, timeout=15,
    )
    if mem_proc.returncode != 0 or not mem_proc.stdout.strip().isdigit():
        print("[FAIL] Could not read Docker VM memory from `docker info`.")
        failed = True
    else:
        status, gib = memory_status(int(mem_proc.stdout.strip()))
        if status == "pass":
            print(f"[PASS] Docker VM memory: {gib:.2f} GiB (>= {MEM_PASS_GIB:.0f} GiB)")
        elif status == "warn":
            print(f"[WARN] Docker VM memory: {gib:.2f} GiB (recommended >= {MEM_PASS_GIB:.0f} GiB; see README Windows note)")
        else:
            print(f"[FAIL] Docker VM memory: {gib:.2f} GiB (< {MEM_WARN_GIB:.0f} GiB minimum)")
            failed = True

    # 3. Published host ports from compose config (read-only; temp .env if missing)
    env_file = ROOT / ".env"
    created_temp_env = False
    try:
        if not env_file.exists() and (ROOT / ".env.example").is_file():
            shutil.copy2(ROOT / ".env.example", env_file)
            created_temp_env = True
        cfg_proc = subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", "--profile", "ingest", "--profile", "orchestrate", "config", "--format", "json"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
    finally:
        if created_temp_env and env_file.exists():
            env_file.unlink()
    if cfg_proc.returncode != 0:
        print(f"[FAIL] Could not parse compose config: {cfg_proc.stderr.strip()}")
        failed = True
    else:
        ports = parse_published_ports(json.loads(cfg_proc.stdout))
        for item in ports:
            port = int(item["port"])
            if is_port_free(port):
                print(f"[PASS] Port {port} ({item['service']}) is free")
            else:
                holder = find_port_holder(port)
                print(f"[FAIL] Port {port} ({item['service']}) is busy (held by {holder})")
                failed = True

    # 4. Data files
    missing_data = [name for name in DATA_FILES if not (ROOT / "data" / "raw" / name).is_file()]
    if missing_data:
        print(f"[FAIL] Missing data file(s): {', '.join(missing_data)}. Run: python scripts/download_data.py")
        failed = True
    else:
        print("[PASS] TLC data files present under data/raw/")

    return 1 if failed else 0


def cmd_up(args: argparse.Namespace) -> int:
    print("[up] Starting stack (base, ingest, orchestrate)...", flush=True)
    env_file = ROOT / ".env"
    env_example = ROOT / ".env.example"
    if not env_file.exists():
        print("[up] .env missing; will copy .env.example -> .env")
        if not args.dry_run:
            shutil.copy2(env_example, env_file)
    for cmd in build_up_commands():
        _run_cmd(cmd, dry_run=args.dry_run, timeout=args.build_timeout_seconds)
    if args.dry_run:
        print(f"[up] Would wait up to {args.timeout_seconds}s for required services, Dagster LOADED, and bronze-stream running.")
        print(f"[up] Dagster UI: {DAGSTER_URL}")
        return 0

    deadline = time.monotonic() + args.timeout_seconds
    expected = compose_env.required_container_names()
    print(f"[up] Waiting up to {args.timeout_seconds}s for stack readiness...", flush=True)
    while time.monotonic() < deadline:
        ps = subprocess.run(["docker", "ps", "--format", "{{.Names}}\t{{.Status}}"], capture_output=True, text=True, timeout=15)
        running = {}
        for line in ps.stdout.splitlines():
            if "\t" in line:
                name, st = line.split("\t", 1)
                running[name] = st
        missing = sorted(expected - set(running))
        unhealthy = sorted(
            n for n in expected
            if n in running
            and (
                "(starting)" in running[n]
                or "(unhealthy)" in running[n]
                or running[n].startswith("Restarting")
            )
        )
        thrift_ok = False
        if not missing and not unhealthy:
            probe = subprocess.run(
                [
                    "docker", "compose", "exec", "-T", "dagster-code", "python", "-c",
                    "from pyhive import hive; c=hive.Connection(host='spark-thrift',port=10000,username='spark'); q=c.cursor(); q.execute('select 1'); q.fetchone(); c.close()",
                ],
                cwd=ROOT, capture_output=True, text=True, timeout=15,
            )
            thrift_ok = probe.returncode == 0
        dagster_ok = False
        if not missing and not unhealthy:
            try:
                ws = _gql("""query{workspaceOrError{... on Workspace{locationEntries{name loadStatus}}}}""", timeout=10)
                entries = ws["workspaceOrError"]["locationEntries"]
                dagster_ok = any(e["name"] == "taxi_pipeline" and e["loadStatus"] == "LOADED" for e in entries)
            except Exception:
                dagster_ok = False
        if not missing and not unhealthy and dagster_ok and thrift_ok:
            print(f"[up] Stack ready! Dagster UI: {DAGSTER_URL}", flush=True)
            return 0
        print(
            f"[up] Waiting... missing={len(missing)} unhealthy={len(unhealthy)} "
            f"thrift_ready={thrift_ok} dagster_loaded={dagster_ok}",
            flush=True,
        )
        time.sleep(5)
    print(f"[FAIL] Timed out after {args.timeout_seconds}s waiting for stack readiness.")
    return 1


def _launch_dagster_job(job_name: str, *, timeout_seconds: int) -> str:
    mutation = """mutation($p:ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId status}} ... on PythonError{message}}}"""
    selector = {"repositoryLocationName": "taxi_pipeline", "repositoryName": "__repository__", "jobName": job_name}
    launched = _gql(mutation, {"p": {"selector": selector}})["launchRun"]
    if launched["__typename"] != "LaunchRunSuccess":
        raise RuntimeError(f"Failed to launch {job_name}: {launched}")
    run_id = launched["run"]["runId"]
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        info = _gql("""query($id:ID!){runOrError(runId:$id){__typename ... on Run{status}}}""", {"id": run_id})["runOrError"]
        st = info.get("status")
        if st == "SUCCESS":
            return run_id
        if st in ("FAILURE", "CANCELED"):
            raise RuntimeError(f"Job {job_name} run {run_id} ended with status {st}")
        time.sleep(5)
    raise TimeoutError(f"Job {job_name} run {run_id} timed out after {timeout_seconds}s")


def cmd_demo(args: argparse.Namespace) -> int:
    print(f"[demo] Running reference jobs and partition {args.partition}...", flush=True)
    if args.dry_run:
        print("[demo] Would launch Dagster job: reference_seed_job")
        print("[demo] Would launch Dagster job: reference_data_job")
        for cmd in build_demo_commands(args.partition):
            _run_cmd(cmd, dry_run=True)
        return 0
    for job in ("reference_seed_job", "reference_data_job"):
        print(f"[demo] Launching {job}...", flush=True)
        rid = _launch_dagster_job(job, timeout_seconds=args.timeout_seconds)
        print(f"[demo] {job} succeeded (run_id={rid})", flush=True)
    for cmd in build_demo_commands(args.partition):
        _run_cmd(cmd, dry_run=False, timeout=args.timeout_seconds)
    print(f"[demo] Partition {args.partition} complete. Next: python scripts/quickstart.py verify", flush=True)
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    print(f"[verify] Verifying partition {args.partition} (read-only)...", flush=True)
    expected = expected_partition_count(args.partition)
    if args.dry_run:
        print(f"[verify] Expected rows for {args.partition} from results/phase4_partition_counts.json: {expected}")
        print("[verify] Would query read-only Bronze/Silver/quarantine counts via `docker compose exec -T dagster-code python ...`")
        print("[verify] Would query latest Dagster run asset check evaluations via GraphQL")
        return 0

    code = f"""from pyhive import hive; import json
c=hive.Connection(host='spark-thrift',port=10000,username='spark'); q=c.cursor()
pk='{args.partition}'
if pk=='outliers':
 f="(to_date(pickup_datetime)<date '2024-01-01' or to_date(pickup_datetime)>date '2024-01-31' or pickup_datetime is null)"
 bf="(to_date(event_time)<date '2024-01-01' or to_date(event_time)>date '2024-01-31' or event_time is null)"
else:
 f=f"to_date(pickup_datetime)=date '{{pk}}'"; bf=f"to_date(event_time)=date '{{pk}}'"
out={{}}
for k,sql in [('bronze_distinct',f'select count(distinct event_id) from phase1.bronze.taxi_trips_raw where {{bf}}'),('silver',f'select count(*) from phase1.silver.silver_trips where {{f}}'),('quarantine',f'select count(*) from phase1.silver.silver_trips_quarantine where {{f}}')]:
 q.execute(sql); out[k]=int(q.fetchone()[0])
print(json.dumps(out)); c.close()"""
    proc = subprocess.run(
        ["docker", "compose", "exec", "-T", "dagster-code", "python", "-c", code],
        cwd=ROOT, capture_output=True, text=True, timeout=args.timeout_seconds, check=True,
    )
    counts = json.loads(proc.stdout.strip().splitlines()[-1])

    q = """query($tags:[ExecutionTag!]){runsOrError(filter:{tags:$tags},limit:1){__typename ... on Runs{results{runId status eventConnection{events{__typename ... on AssetCheckEvaluationEvent{evaluation{checkName success}}}}}}}}"""
    runs = _gql(q, {"tags": [{"key": "dagster/partition", "value": args.partition}]})["runsOrError"]["results"]
    checks_map: dict[str, bool] = {}
    if runs and runs[0].get("status") == "SUCCESS":
        for ev in runs[0].get("eventConnection", {}).get("events", []):
            if ev.get("__typename") == "AssetCheckEvaluationEvent":
                ev_data = ev.get("evaluation") or {}
                checks_map[str(ev_data.get("checkName"))] = bool(ev_data.get("success"))
    checks_passed = bool(checks_map) and all(checks_map.values())

    ok, rows = evaluate_verify(
        partition=args.partition,
        expected_rows=expected,
        bronze_distinct=counts.get("bronze_distinct"),
        silver_rows=counts.get("silver"),
        quarantine_rows=counts.get("quarantine"),
        checks_passed=checks_passed,
        checks_total=len(checks_map),
    )
    print(f"{'Check':<42} {'Observed':<24} {'Expected':<14} Status")
    print("-" * 92)
    for label, obs, exp, st in rows:
        print(f"{label:<42} {obs:<24} {exp:<14} {st}")
    return 0 if ok else 1


def cmd_down(args: argparse.Namespace) -> int:
    project = compose_env.compose_project_name()
    print(f"[down] Stopping stack for project '{project}'...", flush=True)
    if args.volumes and not args.dry_run:
        answer = input(f"Delete ALL named volumes for project '{project}' ({', '.join(PROJECT_VOLUMES)})? Type '{project}' to confirm: ")
        if answer.strip() != project:
            print("[down] Volume deletion cancelled; stopping containers without deleting volumes.")
            args.volumes = False
    for cmd in build_down_commands(delete_volumes=args.volumes):
        _run_cmd(cmd, dry_run=args.dry_run, timeout=args.timeout_seconds)
    print("[down] Done.", flush=True)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="print commands without executing them")
    parser.add_argument("--timeout-seconds", type=int, default=600, help="total wait/command timeout in seconds (default: 600)")
    parser.add_argument("--build-timeout-seconds", type=int, default=2700, help="image build timeout for `up` in seconds (default: 2700)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_check = sub.add_parser("check", help="verify Docker, VM memory, free host ports, and data files")
    p_check.set_defaults(func=cmd_check)

    p_up = sub.add_parser("up", help="build and start base, ingest, and orchestrate services")
    p_up.set_defaults(func=cmd_up)

    p_demo = sub.add_parser("demo", help="materialize reference data and one partition via Dagster")
    p_demo.add_argument("--partition", default=DEFAULT_PARTITION, help=f"partition key to replay (default: {DEFAULT_PARTITION})")
    p_demo.set_defaults(func=cmd_demo)

    p_verify = sub.add_parser("verify", help="verify read-only counts and checks for the demo partition")
    p_verify.add_argument("--partition", default=DEFAULT_PARTITION, help=f"partition key to verify (default: {DEFAULT_PARTITION})")
    p_verify.set_defaults(func=cmd_verify)

    p_down = sub.add_parser("down", help="stop the stack without deleting volumes unless --volumes is confirmed")
    p_down.add_argument("--volumes", action="store_true", help="also delete this project's named Docker volumes after confirmation")
    p_down.set_defaults(func=cmd_down)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.timeout_seconds < 1:
        parser.error("--timeout-seconds must be at least 1")
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
