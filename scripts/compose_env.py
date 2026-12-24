"""Helpers for folder-independent Docker Compose project, container, and volume names."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable, Mapping

DEFAULT_PROJECT_NAME = "taxi-lakehouse-platform"

REQUIRED_SERVICES: tuple[str, ...] = (
    "kafka",
    "seaweedfs",
    "catalog",
    "readiness",
    "spark-thrift",
    "bronze-stream",
    "dagster-code",
    "dagster-webserver",
    "dagster-daemon",
)


def compose_project_name(env: Mapping[str, str] | None = None) -> str:
    """Return the active Compose project name, defaulting to taxi-lakehouse-platform."""
    source = os.environ if env is None else env
    value = (source.get("COMPOSE_PROJECT_NAME") or "").strip()
    return value or DEFAULT_PROJECT_NAME


def container_name(service: str, env: Mapping[str, str] | None = None, *, replica: int = 1) -> str:
    """Return the default Compose v2 container name for a service."""
    return f"{compose_project_name(env)}-{service}-{replica}"


def volume_name(volume: str, env: Mapping[str, str] | None = None) -> str:
    """Return the Compose-prefixed named Docker volume."""
    return f"{compose_project_name(env)}_{volume}"


def required_container_names(env: Mapping[str, str] | None = None) -> set[str]:
    """Return the expected container names for all nine required stack services."""
    return {container_name(svc, env) for svc in REQUIRED_SERVICES}


def compose_cmd(*args: str) -> list[str]:
    """Build a docker compose command list."""
    return ["docker", "compose", *args]


def resolve_container_id(
    service: str,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> str:
    """Look up a running or stopped container ID via `docker compose ps -q <service>`."""
    proc = runner(
        compose_cmd("ps", "-a", "-q", service),
        capture_output=True,
        text=True,
        check=True,
    )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"No container found for Compose service '{service}'")
    return lines[0]


def image_tag(suffix: str, env: Mapping[str, str] | None = None) -> str:
    """Return a project-prefixed image tag."""
    return f"{compose_project_name(env)}-{suffix}"
