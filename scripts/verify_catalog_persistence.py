"""Create an Iceberg table, restart Compose without volumes, and read it back."""

import json
import subprocess
import time
from pathlib import Path


RESULT = Path("results/catalog_persistence.json")
JARS = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2",
    "org.apache.iceberg:iceberg-aws-bundle:1.9.2",
])


def command(args):
    result = subprocess.run(args, capture_output=True, text=True)
    return {"command": args, "returncode": result.returncode, "stdout": result.stdout,
            "stderr": result.stderr}


def spark_job(mode):
    return command(["docker", "compose", "--profile", "validation", "run", "--rm", "spark",
                    f"/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy "
                    f"--packages {JARS} /workspace/scripts/catalog_persistence_job.py {mode}"])


def main():
    steps = []
    result = {"status": "blocked", "table": "phase1.default.catalog_persistence_smoke",
              "expected_rows": [[101, "alpha"], [202, "beta"], [303, "gamma"]], "steps": steps}
    try:
        up = command(["docker", "compose", "up", "-d"])
        steps.append(up)
        if up["returncode"]:
            raise RuntimeError(f"docker compose up failed: {up['stderr'].strip()}")
        write = spark_job("write")
        steps.append(write)
        if write["returncode"]:
            raise RuntimeError(f"Spark write failed: {write['stderr'].strip()}")
        down = command(["docker", "compose", "down"])
        steps.append(down)
        if down["returncode"]:
            raise RuntimeError(f"docker compose down failed: {down['stderr'].strip()}")
        up_again = command(["docker", "compose", "up", "-d"])
        steps.append(up_again)
        if up_again["returncode"]:
            raise RuntimeError(f"docker compose up after down failed: {up_again['stderr'].strip()}")
        time.sleep(10)
        read = spark_job("read")
        steps.append(read)
        if read["returncode"]:
            raise RuntimeError(f"Spark read after restart failed: {read['stderr'].strip()}")
        result["status"] = "passed"
        result["read_output"] = read["stdout"].strip().splitlines()[-1]
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
