"""Phase 4 Correction C: Producer environment equivalence check.

Compares output events from the producer and Dagster images, which install
their shared pinned producer dependencies from requirements-producer.txt.

Cases:
(a) partition 2024-01-15
(b) the outliers partition
(c) the first 10,000 rows

Compares event by event and records overall SHA-256 hash.
Saves results/phase4_producer_equivalence_v2.json.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
import compose_env

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "results"
OUTPUT_FILE = RESULTS_DIR / "phase4_producer_equivalence_v2.json"
DAGSTER_IMAGE = compose_env.image_tag("dagster:1.13.26")


def run_docker(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)


def hash_file_lines(path: Path) -> tuple[int, str, list[str]]:
    hasher = hashlib.sha256()
    line_hashes = []
    count = 0
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            stripped = line.strip()
            if not stripped:
                continue
            h = hashlib.sha256(stripped.encode("utf-8")).hexdigest()
            line_hashes.append(h)
            hasher.update(stripped.encode("utf-8"))
            hasher.update(b"\n")
            count += 1
    return count, hasher.hexdigest(), line_hashes


def differing_events(path_a: Path, path_b: Path, limit: int = 10) -> dict:
    with path_a.open("r", encoding="utf-8") as fa, path_b.open("r", encoding="utf-8") as fb:
        a, b = [line.rstrip("\r\n") for line in fa], [line.rstrip("\r\n") for line in fb]
    mismatches = []
    for index in range(max(len(a), len(b))):
        left = a[index] if index < len(a) else None
        right = b[index] if index < len(b) else None
        if left != right:
            mismatches.append({"event_index_zero_based": index, "producer_event": left,
                               "dagster_event": right})
            if len(mismatches) >= limit:
                break
    return {"mismatch_count_lower_bound": len(mismatches), "first_differences": mismatches}


def main() -> int:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    temp_dir = RESULTS_DIR / "temp_equivalence"
    temp_dir.mkdir(parents=True, exist_ok=True)

    cases = [
        {
            "id": "case_a_2024_01_15",
            "name": "partition_2024-01-15",
            "prod_args": ["--event-date", "2024-01-15"],
            "expected_count": 77033,
        },
        {
            "id": "case_b_outliers",
            "name": "outliers_partition",
            "prod_args": ["--outliers"],
            "expected_count": 18,
        },
        {
            "id": "case_c_first_10000",
            "name": "first_10000_rows",
            "prod_args": ["--max-rows", "10000"],
            "expected_count": 10000,
        },
    ]

    results_data = {
        "status": "running",
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "Byte-for-byte event equivalence for images sharing requirements-producer.txt (kafka-python 2.2.15, pyarrow 25.0.0)",
        "cases": {},
        "images": {
            "producer": {"image": compose_env.image_tag("producer:latest")},
            "dagster": {"image": DAGSTER_IMAGE},
        },
    }

    for role, image in (("producer", compose_env.image_tag("producer:latest")), ("dagster", DAGSTER_IMAGE)):
        proc = run_docker(["docker", "run", "--rm", "--entrypoint", "python", image,
                           "-c", "import platform,kafka,pyarrow; print(platform.python_version()); print(kafka.__version__); print(pyarrow.__version__)"])
        version_lines = proc.stdout.strip().splitlines()
        results_data["images"][role]["python_version"] = version_lines[0]
        results_data["images"][role]["kafka_python_version"] = version_lines[1]
        results_data["images"][role]["pyarrow_version"] = version_lines[2]

    all_identical = True

    for case in cases:
        cid = case["id"]
        print(f"\n--- Running {case['name']} ---")
        file_prod = temp_dir / f"{cid}_prod.jsonl"
        file_dag = temp_dir / f"{cid}_dag.jsonl"

        # 1. Run in producer container
        cmd_prod = [
            "docker", "run", "--rm",
            "-v", f"{ROOT / 'data/raw'}:/data:ro",
            "-v", f"{temp_dir}:/temp_out",
            compose_env.image_tag("producer:latest"),
            "--file", "/data/yellow_tripdata_2024-01.parquet",
            "--rate", "500000",
            "--result-dir", "/temp_out",
            "--dry-run-output", f"/temp_out/{cid}_prod.jsonl",
            *case["prod_args"],
        ]
        t0 = time.monotonic()
        run_docker(cmd_prod)
        prod_elapsed = round(time.monotonic() - t0, 3)

        # 2. Run in dagster container
        cmd_dag = [
            "docker", "run", "--rm",
            "-v", f"{ROOT}:/workspace:ro",
            "-v", f"{ROOT / 'data/raw'}:/data/raw:ro",
            "-v", f"{temp_dir}:/temp_out",
            "-e", "PYTHONPATH=/workspace/src:/opt/dbt-patches",
            "-w", "/workspace",
            DAGSTER_IMAGE,
            "python", "-m", "producer",
            "--file", "/data/raw/yellow_tripdata_2024-01.parquet",
            "--rate", "500000",
            "--result-dir", "/temp_out",
            "--dry-run-output", f"/temp_out/{cid}_dag.jsonl",
            *case["prod_args"],
        ]
        t0 = time.monotonic()
        run_docker(cmd_dag)
        dag_elapsed = round(time.monotonic() - t0, 3)

        # Compare outputs
        c_prod, hash_prod, line_h_prod = hash_file_lines(file_prod)
        c_dag, hash_dag, line_h_dag = hash_file_lines(file_dag)

        counts_match = (c_prod == c_dag == case["expected_count"])
        hashes_match = (hash_prod == hash_dag)
        line_matches = (line_h_prod == line_h_dag)
        identical = counts_match and hashes_match and line_matches

        if not identical:
            all_identical = False

        results_data["cases"][cid] = {
            "name": case["name"],
            "expected_count": case["expected_count"],
            "producer_container_rows": c_prod,
            "dagster_container_rows": c_dag,
            "counts_match": counts_match,
            "producer_container_overall_sha256": hash_prod,
            "dagster_container_overall_sha256": hash_dag,
            "overall_hash_match": hashes_match,
            "all_event_hashes_identical": line_matches,
            "identical": identical,
            "elapsed_seconds": {
                "producer_container": prod_elapsed,
                "dagster_container": dag_elapsed,
            },
        }
        if not identical:
            results_data["cases"][cid]["event_differences"] = differing_events(file_prod, file_dag)
            results_data["all_cases_identical"] = False
            results_data["status"] = "failed"
            results_data["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
            OUTPUT_FILE.write_text(json.dumps(results_data, indent=2) + "\n", encoding="utf-8")
            print(f"FAIL: event difference recorded in {OUTPUT_FILE}; stopping before later cases")
            return 1
        print(f"  Count: {c_prod} (expected {case['expected_count']}), Hash: {hash_prod[:16]}... Match: {identical}")

        # Clean up large temp jsonl files
        file_prod.unlink(missing_ok=True)
        file_dag.unlink(missing_ok=True)

    import shutil
    shutil.rmtree(temp_dir, ignore_errors=True)

    results_data["all_cases_identical"] = all_identical
    results_data["status"] = "passed" if all_identical else "failed"
    results_data["finished_at_utc"] = datetime.now(timezone.utc).isoformat()

    OUTPUT_FILE.write_text(json.dumps(results_data, indent=2) + "\n", encoding="utf-8")
    print(f"\nSaved {OUTPUT_FILE}")
    print(f"Overall equivalence result: {'PASS - IDENTICAL' if all_identical else 'FAIL - DIFFERENCE DETECTED'}")
    return 0 if all_identical else 1


if __name__ == "__main__":
    raise SystemExit(main())
