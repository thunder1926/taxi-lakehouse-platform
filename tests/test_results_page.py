from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_results_page_verifies_source_values():
    result = subprocess.run(
        [sys.executable, "scripts/verify_results_page.py"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    assert "PASS: verified" in result.stdout
    assert (ROOT / "docs/RESULTS.md").is_file()
