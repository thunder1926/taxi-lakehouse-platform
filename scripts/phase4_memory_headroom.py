"""4.0e: Docker VM memory allocation and whole-stack memory measurement.

Records:
- docker info: total memory, CPUs
- Runs the streaming job and Spark Thrift server together under a dbt build
- Samples per-container memory throughout
- Reports whether the stack fits with Dagster added (~0.5 GiB budget)
Saves results/phase4_memory_headroom.json.
"""

import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULT_PATH = ROOT / "results/phase4_memory_headroom.json"


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def call(command, *, env=None, timeout=600, check=True):
    proc = subprocess.run(command, cwd=ROOT, env=env,
                          capture_output=True, text=True, timeout=timeout)
    item = {"command": command, "exit_code": proc.returncode,
            "stdout": proc.stdout[-6000:], "stderr": proc.stderr[-3000:]}
    if check and proc.returncode:
        raise RuntimeError(json.dumps(item, ensure_ascii=False))
    return item


def parse_bytes(text):
    """Parse a docker stats memory string like '2.736GiB / 3GiB' into bytes."""
    text = text.strip()
    multipliers = {
        "b": 1, "kb": 1000, "mb": 1_000_000, "gb": 1_000_000_000,
        "kib": 1024, "mib": 1_048_576, "gib": 1_073_741_824, "tib": 1_099_511_627_776,
    }
    for unit, factor in sorted(multipliers.items(), key=lambda x: -len(x[0])):
        if text.lower().endswith(unit):
            try:
                return int(float(text[:-len(unit)].strip()) * factor)
            except ValueError:
                pass
    return None


class MemSampler:
    def __init__(self):
        self.stop_event = threading.Event()
        self.samples = []
        self.errors = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self.stop_event.is_set():
            try:
                proc = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                    cwd=ROOT, capture_output=True, text=True, timeout=15)
                if proc.returncode:
                    self.errors.append(f"docker stats exit {proc.returncode}: "
                                       f"{proc.stderr.strip()}")
                else:
                    snapshot = {"sampled_at_utc": utc_now(), "containers": {}}
                    for line in proc.stdout.splitlines():
                        if not line.strip():
                            continue
                        try:
                            item = json.loads(line)
                            name = item.get("Name", "")
                            if name.startswith(f"{__import__('compose_env').compose_project_name()}-"):
                                snapshot["containers"][name] = {
                                    "memory_usage": item.get("MemUsage", ""),
                                    "cpu_percent": item.get("CPUPerc", ""),
                                }
                        except json.JSONDecodeError:
                            self.errors.append(f"bad docker stats line: {line!r}")
                    if snapshot["containers"]:
                        self.samples.append(snapshot)
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
            self.stop_event.wait(2)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.thread.join(timeout=20)

    def summarize(self):
        if not self.samples:
            raise RuntimeError(
                "Memory sampler collected zero samples; cannot report peaks")
        per_container = {}
        for snap in self.samples:
            for name, vals in snap["containers"].items():
                entry = per_container.setdefault(name, {"usage_strings": []})
                entry["usage_strings"].append(vals["memory_usage"])
        result = {}
        for name, entry in per_container.items():
            bytes_list = []
            for s in entry["usage_strings"]:
                # e.g. "2.736GiB / 3GiB"
                parts = s.split("/")
                usage_bytes = parse_bytes(parts[0].strip()) if parts else None
                if usage_bytes is not None:
                    bytes_list.append(usage_bytes)
            if bytes_list:
                result[name] = {
                    "peak_bytes": max(bytes_list),
                    "peak_gib": round(max(bytes_list) / 1_073_741_824, 3),
                    "sample_count": len(bytes_list),
                    "peak_usage_string": entry["usage_strings"][
                        bytes_list.index(max(bytes_list))],
                }
            else:
                result[name] = {"peak_bytes": None, "sample_count": 0,
                                "usage_strings_sample": entry["usage_strings"][:3]}
        return result


def get_docker_info():
    proc = subprocess.run(["docker", "info", "--format", "{{json .}}"],
                          cwd=ROOT, capture_output=True, text=True, timeout=30)
    if proc.returncode:
        return {"error": proc.stderr.strip()}
    try:
        info = json.loads(proc.stdout)
        return {
            "total_memory_bytes": info.get("MemTotal"),
            "total_memory_gib": round(info.get("MemTotal", 0) / 1_073_741_824, 3),
            "ncpu": info.get("NCPU"),
            "docker_version": info.get("ServerVersion"),
            "operating_system": info.get("OperatingSystem"),
        }
    except json.JSONDecodeError:
        return {"raw": proc.stdout[:1000]}


def main():
    env = os.environ.copy()
    result = {
        "status": "running",
        "started_at_utc": utc_now(),
        "purpose": (
            "Phase 4.0e: Docker VM memory allocation and whole-stack peak memory "
            "with Spark stream + Thrift + dbt build running simultaneously"
        ),
    }

    # Docker VM info
    result["docker_info"] = get_docker_info()
    total_gib = result["docker_info"].get("total_memory_gib", 0)

    # Compose memory limits (from compose.yaml)
    result["compose_memory_limits"] = {
        "kafka": "1536 MiB (1.5 GiB)",
        "seaweedfs": "1536 MiB (1.5 GiB)",
        "catalog": "768 MiB",
        "readiness": "512 MiB",
        "init": "512 MiB",
        "spark_thrift": "3072 MiB (3 GiB)",
        "bronze_stream": "3072 MiB (3 GiB)",
        "dbt": "1024 MiB (1 GiB)",
        "total_configured_gib": round(
            (1536 + 1536 + 768 + 512 + 512 + 3072 + 3072 + 1024) / 1024, 2),
        "dagster_webserver_daemon_budget_gib": 0.5,
        "total_with_dagster_gib": round(
            (1536 + 1536 + 768 + 512 + 512 + 3072 + 3072 + 1024) / 1024 + 0.5, 2),
    }

    sampler = MemSampler()
    try:
        # Bring base stack up
        call(["docker", "compose", "up", "-d"], env=env)

        # Start Spark Thrift (transform profile)
        call(["docker", "compose", "--profile", "transform", "up", "-d",
              "spark-thrift"], env=env)
        time.sleep(10)  # let Thrift JVM settle

        # Start streaming job (ingest profile) simultaneously
        # First ensure stream was stopped cleanly (best-effort)
        subprocess.run(
            ["docker", "compose", "--profile", "ingest", "stop", "bronze-stream"],
            cwd=ROOT, env=env, capture_output=True, text=True, timeout=30)
        call(["docker", "compose", "--profile", "ingest", "up", "-d",
              "bronze-stream"], env=env)
        time.sleep(5)

        # Start sampler
        sampler.start()
        result["sampling_started_at_utc"] = utc_now()

        # Run dbt build while stream and thrift are both up
        dbt_result_name = "phase4_memory_headroom_dbt_build"
        dbt_result_path = ROOT / f"results/{dbt_result_name}.json"
        if dbt_result_path.exists():
            dbt_result_path.unlink()
        call(["powershell", "-NoProfile", "-File",
              "scripts/phase3_run_dbt_build.ps1",
              "-ResultName", dbt_result_name],
             env=env, timeout=4800)
        dbt_build = json.loads(dbt_result_path.read_text(encoding="utf-8-sig"))
        result["dbt_build"] = {
            "exit_code": dbt_build.get("dbt_build_exit_code"),
            "status": dbt_build.get("status"),
            "summary": dbt_build.get("dbt_summary"),
        }
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["status"] = "failed"
    finally:
        sampler.stop()
        # Cleanly stop bronze-stream so it does not idle in background
        subprocess.run(
            ["docker", "compose", "--profile", "ingest", "stop", "bronze-stream"],
            cwd=ROOT, env=env, capture_output=True, text=True, timeout=30)

    result["sampling_stopped_at_utc"] = utc_now()
    result["sample_count"] = len(sampler.samples)
    if sampler.errors:
        result["sampler_errors"] = sampler.errors[:20]

    try:
        summary = sampler.summarize()
        result["per_container_peaks"] = summary
        # Whole-stack peak: sum of all container peaks at the same instant is not
        # directly measurable; we report sum of per-container peaks as an upper bound.
        total_peak_bytes = sum(
            v.get("peak_bytes", 0) or 0 for v in summary.values())
        result["whole_stack_peak_sum_gib"] = round(
            total_peak_bytes / 1_073_741_824, 3)
        result["docker_vm_total_gib"] = total_gib
        result["headroom_analysis"] = {
            "total_configured_limit_gib": result["compose_memory_limits"][
                "total_configured_gib"],
            "peak_observed_sum_gib": result["whole_stack_peak_sum_gib"],
            "dagster_budget_gib": 0.5,
            "fits_with_dagster": (
                result["whole_stack_peak_sum_gib"] + 0.5 <= total_gib
                if total_gib > 0 else None),
            "note": (
                "whole_stack_peak_sum_gib is the sum of each container's "
                "individual peak — an upper bound, not a simultaneous snapshot. "
                "Per-container peaks may not have occurred at the same instant."
            ),
        }
        if result.get("status") == "running":
            result["status"] = "passed"
    except RuntimeError as exc:
        result["sampler_summary_error"] = str(exc)
        result["status"] = "failed"

    result["finished_at_utc"] = utc_now()
    RESULT_PATH.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result.get("status") == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
