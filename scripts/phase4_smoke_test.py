"""Phase 4 Smoke Test: Materialize 2024-01-15, 2024-01-16, outliers, then marts.

Requirements:
- Run on existing full-month data with bronze-stream running, no resets, max 1 concurrent run.
- Partitions: 2024-01-15, 2024-01-16, outliers, then marts.
- Record per partition:
  - rows published, producer rate, wait time, bronze distinct event_ids vs expected,
  - silver and quarantine count in window,
  - asset checks results.
- Recompute whole-table row counts and business checksums with phase4_baseline.py and verify they still match results/phase4_baseline.json.
- Sample all container memory every 2s, plus SeaweedFS cgroup memory.stat (anon, file, active_file).
- Record OOMKilled and RestartCount for every container afterwards.
- Save results to results/phase4_asset_smoke.json.
"""

from __future__ import annotations

import json
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "results"
SMOKE_RESULT_PATH = RESULTS_DIR / "phase4_asset_smoke.json"
BASELINE_PATH = RESULTS_DIR / "phase4_baseline.json"
TEMP_BASELINE_CHECK = RESULTS_DIR / "phase4_smoke_baseline_check.json"
GRAPHQL_URL = "http://localhost:3000/graphql"


def parse_bytes(s: str) -> int:
    """Parse docker memory string like '123.4MiB', '1.2GiB', '500B' to integer bytes."""
    s = s.strip()
    match = re.match(r"^([0-9.]+)\s*([a-zA-Z]+)$", s)
    if not match:
        return 0
    val, unit = float(match.group(1)), match.group(2).lower()
    multipliers = {
        "b": 1,
        "kib": 1024,
        "kb": 1000,
        "mib": 1024**2,
        "mb": 1000**2,
        "gib": 1024**3,
        "gb": 1000**3,
        "tib": 1024**4,
        "tb": 1000**4,
    }
    return int(val * multipliers.get(unit, 1))


class MemorySampler(threading.Thread):
    def __init__(self, interval_seconds: float = 2.0):
        super().__init__(daemon=True)
        self.interval = interval_seconds
        self.stop_event = threading.Event()
        self.samples: list[dict] = []
        self.container_peaks: dict[str, dict] = {}
        self.seaweed_samples: list[dict] = []
        self.seaweed_peak: dict = {}

    def run(self):
        while not self.stop_event.is_set():
            t = time.time()
            sample_point = {"timestamp": t, "containers": {}}
            try:
                # docker stats --no-stream --format "{{json .}}"
                out = subprocess.check_output(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                    text=True,
                    timeout=10,
                )
                for line in out.strip().splitlines():
                    if not line:
                        continue
                    c = json.loads(line)
                    name = c.get("Name")
                    mem_str = c.get("MemUsage", "").split("/")[0].strip()
                    mem_bytes = parse_bytes(mem_str)
                    sample_point["containers"][name] = {
                        "usage_str": mem_str,
                        "usage_bytes": mem_bytes,
                    }
                    if name not in self.container_peaks or mem_bytes > self.container_peaks[name]["peak_bytes"]:
                        self.container_peaks[name] = {
                            "container": name,
                            "peak_bytes": mem_bytes,
                            "peak_human": f"{mem_bytes / (1024**2):.2f} MiB",
                            "peak_gib": round(mem_bytes / (1024**3), 3),
                        }
            except Exception as e:
                pass

            # SeaweedFS cgroup memory.stat
            try:
                sw_stat = subprocess.check_output(
                    ["docker", "exec", __import__("compose_env").container_name("seaweedfs"), "cat", "/sys/fs/cgroup/memory.stat"],
                    text=True,
                    timeout=5,
                )
                sw_dict = {}
                for line in sw_stat.strip().splitlines():
                    parts = line.split()
                    if len(parts) == 2 and parts[1].isdigit():
                        sw_dict[parts[0]] = int(parts[1])
                sw_entry = {
                    "timestamp": t,
                    "anon_bytes": sw_dict.get("anon", 0),
                    "file_bytes": sw_dict.get("file", 0),
                    "active_file_bytes": sw_dict.get("active_file", 0),
                    "inactive_file_bytes": sw_dict.get("inactive_file", 0),
                }
                self.seaweed_samples.append(sw_entry)
                total_sw = sw_dict.get("anon", 0) + sw_dict.get("file", 0)
                if not self.seaweed_peak or total_sw > self.seaweed_peak.get("total_bytes", 0):
                    self.seaweed_peak = {
                        "total_bytes": total_sw,
                        "total_human": f"{total_sw / (1024**2):.2f} MiB",
                        "anon_bytes": sw_dict.get("anon", 0),
                        "anon_human": f"{sw_dict.get('anon', 0) / (1024**2):.2f} MiB",
                        "file_bytes": sw_dict.get("file", 0),
                        "file_human": f"{sw_dict.get('file', 0) / (1024**2):.2f} MiB",
                        "active_file_bytes": sw_dict.get("active_file", 0),
                        "active_file_human": f"{sw_dict.get('active_file', 0) / (1024**2):.2f} MiB",
                    }
            except Exception:
                pass

            if sample_point["containers"]:
                self.samples.append(sample_point)

            self.stop_event.wait(self.interval)

    def stop(self):
        self.stop_event.set()


def graphql_call(query: str, variables: dict | None = None) -> dict:
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    req = urllib.request.Request(
        GRAPHQL_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read().decode("utf-8"))


def launch_and_wait_job(job_name: str, partition_key: str | None = None) -> dict:
    """Launch a Dagster job and wait until completion, returning final details."""
    launch_mutation = """
    mutation LaunchJobRun($executionParams: ExecutionParams!) {
      launchRun(executionParams: $executionParams) {
        __typename
        ... on LaunchRunSuccess {
          run {
            runId
            status
          }
        }
        ... on RunConfigValidationInvalid {
          pipelineName
          errors {
            message
            reason
          }
        }
        ... on PythonError {
          message
          stack
        }
      }
    }
    """
    selector = {
        "repositoryLocationName": "taxi_pipeline",
        "repositoryName": "__repository__",
        "jobName": job_name,
    }
    execution_params = {"selector": selector}
    if partition_key:
        execution_params["executionMetadata"] = {
            "tags": [{"key": "dagster/partition", "value": partition_key}]
        }

    res = graphql_call(launch_mutation, {"executionParams": execution_params})
    launch_res = res.get("data", {}).get("launchRun", {})
    if launch_res.get("__typename") != "LaunchRunSuccess":
        raise RuntimeError(f"Failed to launch job {job_name} ({partition_key}): {json.dumps(launch_res)}")

    run_id = launch_res["run"]["runId"]
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Launched {job_name} (partition={partition_key}) -> runId: {run_id}", flush=True)

    status_query = """
    query GetRunStatus($runId: ID!) {
      runOrError(runId: $runId) {
        __typename
        ... on Run {
          runId
          status
          stepStats {
            stepKey
            status
          }
        }
      }
    }
    """

    t0 = time.time()
    while True:
        time.sleep(4)
        st = graphql_call(status_query, {"runId": run_id})
        run_data = st["data"]["runOrError"]
        status = run_data["status"]
        elapsed = round(time.time() - t0, 1)
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Run {run_id} status: {status} ({elapsed}s)", flush=True)
        if status in ("SUCCESS", "FAILURE", "CANCELED"):
            if status != "SUCCESS":
                try:
                    err_q = """
                    query GetRunErrors($runId: ID!) {
                      runOrError(runId: $runId) {
                        ... on Run {
                          stepStats { stepKey status }
                        }
                      }
                    }
                    """
                    err_det = graphql_call(err_q, {"runId": run_id})
                    print("Run error step stats:", json.dumps(err_det, indent=2), flush=True)
                except Exception:
                    pass
                raise RuntimeError(f"Run {run_id} failed with status {status}")
            break

    # Fetch full run details: assetMaterializations and assetChecks
    details_query = """
    query GetRunDetails($runId: ID!) {
      runOrError(runId: $runId) {
        __typename
        ... on Run {
          runId
          status
          startTime
          endTime
          stepStats {
            stepKey
            status
          }
          assetMaterializations {
            assetKey { path }
            partition
            metadataEntries {
              label
              __typename
              ... on IntMetadataEntry { intValue }
              ... on FloatMetadataEntry { floatValue }
              ... on TextMetadataEntry { text }
              ... on BoolMetadataEntry { boolValue }
            }
          }
          eventConnection {
            events {
              __typename
              ... on AssetCheckEvaluationEvent {
                stepKey
                evaluation {
                  checkName
                  assetKey { path }
                  success
                  description
                  metadataEntries {
                    label
                    __typename
                    ... on IntMetadataEntry { intValue }
                    ... on FloatMetadataEntry { floatValue }
                    ... on TextMetadataEntry { text }
                    ... on BoolMetadataEntry { boolValue }
                  }
                }
              }
            }
          }
        }
      }
    }
    """
    det = graphql_call(details_query, {"runId": run_id})
    return det["data"]["runOrError"]


def query_thrift_counts(pk: str) -> dict[str, int]:
    """Query Thrift directly for silver and quarantine row count in the partition window."""
    import tempfile, os
    if pk == "outliers":
        silver_q = (
            "select count(1) from phase1.silver.silver_trips "
            "where (to_date(pickup_datetime) < date '2024-01-01' "
            "or to_date(pickup_datetime) > date '2024-01-31' "
            "or pickup_datetime is null)"
        )
        quarantine_q = (
            "select count(1) from phase1.silver.silver_trips_quarantine "
            "where (to_date(pickup_datetime) < date '2024-01-01' "
            "or to_date(pickup_datetime) > date '2024-01-31' "
            "or pickup_datetime is null)"
        )
    else:
        silver_q = (
            f"select count(1) from phase1.silver.silver_trips "
            f"where to_date(pickup_datetime) = date '{pk}'"
        )
        quarantine_q = (
            f"select count(1) from phase1.silver.silver_trips_quarantine "
            f"where to_date(pickup_datetime) = date '{pk}'"
        )

    script_lines = [
        "from pyhive import hive",
        "conn = hive.Connection(host='spark-thrift', port=10000, username='spark')",
        "cur = conn.cursor()",
        f"cur.execute({silver_q!r})",
        "s = cur.fetchone()[0]",
        f"cur.execute({quarantine_q!r})",
        "q = cur.fetchone()[0]",
        "conn.close()",
        "print(str(s) + ',' + str(q))",
    ]
    script_content = "\n".join(script_lines) + "\n"
    # Write to a temp location inside the workspace that the container can read
    tmp_path = ROOT / "results" / "_smoke_query_tmp.py"
    tmp_path.write_text(script_content, encoding="utf-8")

    out = subprocess.check_output(
        ["docker", "exec", __import__("compose_env").container_name("dagster-code"),
         "python", f"/workspace/results/_smoke_query_tmp.py"],
        text=True,
        stderr=subprocess.DEVNULL,
    ).strip()
    s_cnt, q_cnt = [int(x) for x in out.split(",")]
    return {"silver_rows_in_window": s_cnt, "quarantine_rows_in_window": q_cnt}


def get_container_exit_states() -> list[dict]:
    out = subprocess.check_output(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            f"name={__import__('compose_env').compose_project_name()}",
            "--format",
            "{{.Names}}\t{{.State}}\t{{.Status}}",
        ],
        text=True,
    )
    results = []
    for line in out.strip().splitlines():
        if not line:
            continue
        cname = line.split("\t")[0]
        insp_str = subprocess.check_output(
            ["docker", "inspect", cname, "--format", "{{json .State}}"],
            text=True,
        )
        st = json.loads(insp_str.strip())
        results.append({
            "container": cname,
            "status": st.get("Status"),
            "oom_killed": st.get("OOMKilled", False),
            "restart_count": st.get("RestartCount", 0),
            "exit_code": st.get("ExitCode", 0),
        })
    return results


def main():
    print("=== NYC TLC Taxi Platform: Phase 4.4 Smoke Test ===", flush=True)

    # 1. Start Memory Sampler
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Starting memory sampler (every 2s)...", flush=True)
    sampler = MemorySampler(interval_seconds=2.0)
    sampler.start()

    partitions = ["2024-01-15", "2024-01-16", "outliers"]
    partition_results = {}

    try:
        # 2. Materialize partitions sequentially
        for pk in partitions:
            print(f"\n[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] ---> Materializing partition: {pk} <---", flush=True)
            run_details = launch_and_wait_job("partition_pipeline_job", partition_key=pk)

            # Extract replay metadata
            replay_meta = {}
            for mat in run_details.get("assetMaterializations", []):
                key = "/".join(mat.get("assetKey", {}).get("path", []))
                if key == "bronze/taxi_trips_raw":
                    for entry in mat.get("metadataEntries", []):
                        lbl = entry.get("label")
                        for f in ("intValue", "floatValue", "text", "boolValue"):
                            if f in entry and entry[f] is not None:
                                replay_meta[lbl] = entry[f]
                                break

            # Extract asset checks
            asset_checks = []
            for ev_wrap in run_details.get("eventConnection", {}).get("events", []):
                if ev_wrap.get("__typename") == "AssetCheckEvaluationEvent":
                    ev = ev_wrap.get("evaluation", {})
                    chk_name = ev.get("checkName")
                    key = "/".join(ev.get("assetKey", {}).get("path", []))
                    passed = ev.get("success", False)
                    meta = {}
                    for entry in ev.get("metadataEntries", []):
                        lbl = entry.get("label")
                        for f in ("intValue", "floatValue", "text", "boolValue"):
                            if f in entry and entry[f] is not None:
                                meta[lbl] = entry[f]
                                break
                    asset_checks.append({
                        "check_name": chk_name,
                        "asset": key,
                        "passed": passed,
                        "metadata": meta,
                    })

            # Query direct counts in window
            direct_counts = query_thrift_counts(pk)

            partition_results[pk] = {
                "partition_key": pk,
                "run_id": run_details.get("runId"),
                "status": run_details.get("status"),
                "rows_published": replay_meta.get("rows_published"),
                "producer_rate_rows_per_second": replay_meta.get("producer_rate_rows_per_second"),
                "wait_time_seconds": replay_meta.get("wait_time_seconds"),
                "bronze_distinct_event_ids": replay_meta.get("bronze_distinct_event_ids"),
                "expected_rows": replay_meta.get("expected_rows"),
                "silver_count_in_window": direct_counts["silver_rows_in_window"],
                "quarantine_count_in_window": direct_counts["quarantine_rows_in_window"],
                "asset_checks": asset_checks,
            }
            print(f"Partition {pk} summary: {json.dumps(partition_results[pk], indent=2)}", flush=True)

        # 3. Materialize unpartitioned marts
        print(f"\n[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] ---> Materializing unpartitioned marts <---", flush=True)
        marts_run_details = launch_and_wait_job("marts_job")
        marts_materialized = []
        for mat in marts_run_details.get("assetMaterializations", []):
            marts_materialized.append("/".join(mat.get("assetKey", {}).get("path", [])))

        marts_result = {
            "run_id": marts_run_details.get("runId"),
            "status": marts_run_details.get("status"),
            "marts_materialized": marts_materialized,
        }

    finally:
        # Stop memory sampler
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Stopping memory sampler...", flush=True)
        sampler.stop()
        sampler.join(timeout=5)

    # 4. Invariant check on memory samples
    sample_count = len(sampler.samples)
    print(f"Collected {sample_count} memory samples and {len(sampler.seaweed_samples)} SeaweedFS samples.", flush=True)
    if sample_count == 0:
        raise RuntimeError("FATAL: Memory sampler collected zero samples! Rule 8 violated.")

    # 5. Capture Container Exit States
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Inspecting container exit states (OOMKilled, RestartCount)...", flush=True)
    exit_states = get_container_exit_states()

    # 6. Recompute whole-table row counts and business checksums with phase4_baseline.py
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] Running phase4_baseline.py to verify whole-table invariants...", flush=True)
    baseline_check_cmd = [
        "docker", "exec", __import__("compose_env").container_name("spark-thrift"),
        "/opt/spark/bin/spark-submit",
        "--master", "local",
        "--conf", "spark.sql.catalog.phase1=org.apache.iceberg.spark.SparkCatalog",
        "--conf", "spark.sql.catalog.phase1.type=rest",
        "--conf", "spark.sql.catalog.phase1.uri=http://catalog:8181",
        "--conf", "spark.sql.catalog.phase1.warehouse=s3://warehouse/",
        "--conf", "spark.sql.catalog.phase1.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
        "--conf", "spark.sql.catalog.phase1.s3.endpoint=http://seaweedfs:8333",
        "--conf", "spark.sql.catalog.phase1.s3.path-style-access=true",
        "--conf", "spark.sql.catalog.phase1.s3.region=us-east-1",
        "--conf", "spark.sql.defaultCatalog=phase1",
        "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "/workspace/scripts/phase4_baseline.py",
        "/workspace/results/phase4_smoke_baseline_check.json",
    ]
    subprocess.check_call(baseline_check_cmd)

    new_baseline_data = json.loads(TEMP_BASELINE_CHECK.read_text(encoding="utf-8"))
    ref_baseline_data = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))

    # Compare table by table
    comparison = {}
    all_matched = True
    for tname in ["silver_trips", "silver_trips_quarantine", "fact_trips",
                  "mart_daily_revenue_by_borough", "mart_hourly_demand_by_zone", "mart_top_pickup_zones_daily"]:
        ref_t = ref_baseline_data["tables"][tname]
        new_t = new_baseline_data["tables"][tname]
        cnt_match = (ref_t["row_count"] == new_t["row_count"])
        hash_match = (ref_t["business_hash_sum"] == new_t["business_hash_sum"])
        cols_match = (ref_t["business_columns"] == new_t["business_columns"])
        tbl_ok = cnt_match and hash_match and cols_match
        if not tbl_ok:
            all_matched = False
        comparison[tname] = {
            "table": ref_t["table"],
            "expected_row_count": ref_t["row_count"],
            "actual_row_count": new_t["row_count"],
            "count_matches": cnt_match,
            "expected_business_hash_sum": ref_t["business_hash_sum"],
            "actual_business_hash_sum": new_t["business_hash_sum"],
            "hash_matches": hash_match,
            "columns_match": cols_match,
            "table_passed": tbl_ok,
        }

    # Construct final result
    smoke_result = {
        "status": "passed" if all_matched else "failed",
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "Phase 4.4 Smoke Test: Materialize 2024-01-15, 2024-01-16, outliers, then marts under Dagster",
        "partitions": partition_results,
        "marts": marts_result,
        "baseline_verification": {
            "all_tables_match": all_matched,
            "table_comparisons": comparison,
        },
        "memory_metrics": {
            "total_samples_collected": sample_count,
            "container_peaks": sampler.container_peaks,
            "seaweedfs_cgroup_peak": sampler.seaweed_peak,
        },
        "container_exit_states": exit_states,
    }

    SMOKE_RESULT_PATH.write_text(json.dumps(smoke_result, indent=2) + "\n", encoding="utf-8")
    print(f"\n[DONE] Saved smoke test results to {SMOKE_RESULT_PATH}", flush=True)
    print(f"All tables baseline match: {all_matched}", flush=True)


if __name__ == "__main__":
    main()
