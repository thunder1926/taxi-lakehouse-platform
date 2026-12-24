"""Unit tests for folder-independent Compose naming helpers."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import compose_env  # noqa: E402


def test_default_project_name() -> None:
    assert compose_env.compose_project_name({}) == "taxi-lakehouse-platform"
    assert compose_env.compose_project_name({"COMPOSE_PROJECT_NAME": "  "}) == "taxi-lakehouse-platform"


def test_custom_project_name_from_env() -> None:
    env = {"COMPOSE_PROJECT_NAME": "my-lakehouse"}
    assert compose_env.compose_project_name(env) == "my-lakehouse"
    assert compose_env.container_name("bronze-stream", env) == "my-lakehouse-bronze-stream-1"
    assert compose_env.container_name("kafka", env, replica=2) == "my-lakehouse-kafka-2"
    assert compose_env.volume_name("bronze-checkpoints", env) == "my-lakehouse_bronze-checkpoints"
    assert compose_env.image_tag("dagster:1.13.26", env) == "my-lakehouse-dagster:1.13.26"


def test_required_container_names_default() -> None:
    names = compose_env.required_container_names({})
    assert len(names) == 9
    assert "taxi-lakehouse-platform-bronze-stream-1" in names
    assert "taxi-lakehouse-platform-readiness-1" in names
    assert "taxi-lakehouse-platform-dagster-code-1" in names


def test_resolve_container_id_uses_docker_compose_ps() -> None:
    calls: list[list[str]] = []

    def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="abc123def456\n", stderr="")

    cid = compose_env.resolve_container_id("dagster-code", runner=fake_run)
    assert cid == "abc123def456"
    assert calls == [["docker", "compose", "ps", "-a", "-q", "dagster-code"]]


def test_resolve_container_id_raises_when_missing() -> None:
    def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    with pytest.raises(RuntimeError, match="No container found"):
        compose_env.resolve_container_id("nonexistent", runner=fake_run)
