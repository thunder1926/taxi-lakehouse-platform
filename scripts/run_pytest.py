"""Run pytest and persist the full output and exact summary line."""

import json
import subprocess
import sys
from pathlib import Path


def main():
    command = [sys.executable, "-m", "pytest"]
    proc = subprocess.run(command, capture_output=True, text=True)
    output = proc.stdout + proc.stderr
    Path("results").mkdir(exist_ok=True)
    Path("results/pytest.log").write_text(output, encoding="utf-8")
    lines = [line.strip() for line in output.splitlines() if line.startswith("=========================") and ("passed" in line or "failed" in line)]
    summary = lines[-1] if lines else f"pytest exited {proc.returncode}; no summary line produced"
    result = {"command": command, "exit_code": proc.returncode,
              "summary_line": summary, "output_file": "results/pytest.log"}
    Path("results/pytest_summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(summary)
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
