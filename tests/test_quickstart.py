"""Unit tests for scripts/quickstart.py (no Docker required)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import quickstart  # noqa: E402


def test_argument_parsing() -> None:
    parser = quickstart.build_parser()
    args = parser.parse_args(["--dry-run", "--timeout-seconds", "120", "up"])
    assert args.dry_run is True
    assert args.timeout_seconds == 120
    assert args.command == "up"

    d_args = parser.parse_args(["demo", "--partition", "outliers"])
    assert d_args.command == "demo"
    assert d_args.partition == "outliers"

    dn_args = parser.parse_args(["down", "--volumes"])
    assert dn_args.command == "down"
    assert dn_args.volumes is True


def test_memory_thresholds() -> None:
    gib = 1024**3
    assert quickstart.memory_status(int(6.9 * gib))[0] == "fail"
    assert quickstart.memory_status(int(7.0 * gib))[0] == "warn"
    assert quickstart.memory_status(int(8.9 * gib))[0] == "warn"
    assert quickstart.memory_status(int(9.0 * gib))[0] == "pass"
    assert quickstart.memory_status(int(10.0 * gib))[0] == "pass"


def test_parse_published_ports() -> None:
    cfg = {
        "services": {
            "dagster-webserver": {"ports": [{"published": "3000", "protocol": "tcp"}]},
            "kafka": {"ports": [{"published": "9092", "protocol": "tcp"}]},
            "seaweedfs": {"ports": [{"published": "8333"}, {"published": "9333"}]},
            "catalog": {"ports": [{"published": "8181"}]},
            "internal-only": {},
        }
    }
    ports = quickstart.parse_published_ports(cfg)
    assert [p["port"] for p in ports] == [3000, 8181, 8333, 9092, 9333]
    assert ports[0]["service"] == "dagster-webserver"


def test_dry_run_command_lists(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "demo-proj")
    up_cmds = quickstart.build_up_commands()
    assert up_cmds == [
        ["docker", "compose", "--profile", "ingest", "--profile", "orchestrate", "up", "-d", "--build"]
    ]
    demo_cmds = quickstart.build_demo_commands("2024-01-15")
    assert demo_cmds[0][-2:] == ["--only", "2024-01-15"]

    down_cmds = quickstart.build_down_commands(delete_volumes=False)
    assert len(down_cmds) == 1
    assert "--volumes" not in down_cmds[0] and "-v" not in down_cmds[0]

    down_vol_cmds = quickstart.build_down_commands(delete_volumes=True)
    assert len(down_vol_cmds) == 2
    assert down_vol_cmds[1][:3] == ["docker", "volume", "rm"]
    assert "demo-proj_bronze-checkpoints" in down_vol_cmds[1]


def test_expected_partition_count_reads_file() -> None:
    count = quickstart.expected_partition_count("2024-01-15")
    assert count == 77033


def test_evaluate_verify_pass_and_fail() -> None:
    ok, rows = quickstart.evaluate_verify(
        partition="2024-01-15",
        expected_rows=77033,
        bronze_distinct=77033,
        silver_rows=77032,
        quarantine_rows=1,
        checks_passed=True,
        checks_total=19,
    )
    assert ok is True
    assert all(r[3] == "PASS" for r in rows)

    bad, bad_rows = quickstart.evaluate_verify(
        partition="2024-01-15",
        expected_rows=77033,
        bronze_distinct=77030,
        silver_rows=77029,
        quarantine_rows=1,
        checks_passed=False,
        checks_total=19,
    )
    assert bad is False
    assert any(r[3] == "FAIL" for r in bad_rows)


def test_dry_run_exits_zero_without_running_docker(capsys: pytest.CaptureFixture[str]) -> None:
    for argv in (["--dry-run", "check"], ["--dry-run", "up"], ["--dry-run", "demo"], ["--dry-run", "verify"], ["--dry-run", "down"]):
        assert quickstart.main(argv) == 0
    out = capsys.readouterr().out
    assert "2024-01-15" in out
    assert "http://localhost:3000" in out
