"""Install the complete pinned host requirements with a 10-minute cap."""

import json
import subprocess
import sys
from pathlib import Path


RESULT = Path("results/dependency_install.json")
command = [sys.executable, "-m", "pip", "install", "--disable-pip-version-check",
           "--timeout", "30", "--retries", "2", "-r", "requirements.txt"]
try:
    process = subprocess.run(command, capture_output=True, text=True, timeout=600)
    result = {"command": command, "exit_code": process.returncode,
              "stdout": process.stdout, "stderr": process.stderr,
              "timeout_seconds": 600, "status": "passed" if process.returncode == 0 else "failed"}
except subprocess.TimeoutExpired as exc:
    result = {"command": command, "exit_code": None,
              "stdout": (exc.stdout or b"").decode(errors="replace") if isinstance(exc.stdout, bytes) else exc.stdout,
              "stderr": (exc.stderr or b"").decode(errors="replace") if isinstance(exc.stderr, bytes) else exc.stderr,
              "timeout_seconds": 600, "status": "timed_out"}
RESULT.parent.mkdir(exist_ok=True)
RESULT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
print(json.dumps({"status": result["status"], "exit_code": result["exit_code"],
                  "result_file": str(RESULT)}, indent=2))
if result["status"] != "passed":
    raise SystemExit(1)
