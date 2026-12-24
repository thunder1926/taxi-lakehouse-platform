"""Offline check that every local path referenced in compose.yaml exists."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
COMPOSE_PATH = ROOT / "compose.yaml"
SCRIPT_PATH_RE = re.compile(r"/(?:workspace|app|dbt)/([A-Za-z0-9_./\-]+\.(?:py|sh|yaml|yml))")


def collect_missing_references(compose_path: Path = COMPOSE_PATH) -> list[str]:
    """Parse compose.yaml and return human-readable entries for any missing local path."""
    repo_root = compose_path.resolve().parent
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    missing: list[str] = []

    for svc_name, svc in sorted((data.get("services") or {}).items()):
        build = svc.get("build")
        if isinstance(build, dict):
            ctx_raw = build.get("context") or "."
            ctx_path = (repo_root / ctx_raw).resolve()
            if not ctx_path.exists():
                missing.append(f"{svc_name}: build.context={ctx_raw}")
            df_raw = build.get("dockerfile")
            if df_raw:
                df_path = (ctx_path / df_raw).resolve()
                if not df_path.is_file():
                    missing.append(f"{svc_name}: build.dockerfile={df_raw} (in {ctx_raw})")

        env_files = svc.get("env_file")
        if isinstance(env_files, str):
            env_files = [env_files]
        for entry in env_files or []:
            raw = entry.get("path") if isinstance(entry, dict) else entry
            if not raw or Path(str(raw)).name == ".env":
                continue
            if not (repo_root / str(raw)).exists():
                missing.append(f"{svc_name}: env_file={raw}")

        for vol in svc.get("volumes") or []:
            if isinstance(vol, str):
                parts = vol.split(":")
                if len(parts) < 2:
                    continue
                src = parts[0]
                if not (src.startswith(".") or src.startswith("/")):
                    continue
            elif isinstance(vol, dict) and vol.get("type") == "bind":
                src = str(vol.get("source") or "")
            else:
                continue
            norm = src.replace("\\", "/").rstrip("/")
            if norm.endswith("data/raw"):
                continue
            if not (repo_root / src).exists():
                missing.append(f"{svc_name}: bind_mount={src}")

        for field in ("entrypoint", "command"):
            val = svc.get(field)
            if not val:
                continue
            joined = " ".join(str(x) for x in (val if isinstance(val, list) else [val]))
            for match in SCRIPT_PATH_RE.finditer(joined):
                rel = match.group(1)
                if not (repo_root / rel).exists():
                    missing.append(f"{svc_name}: {field}={rel}")

        hc = svc.get("healthcheck") or {}
        hc_test = hc.get("test")
        if hc_test:
            joined = " ".join(str(x) for x in (hc_test if isinstance(hc_test, list) else [hc_test]))
            for match in SCRIPT_PATH_RE.finditer(joined):
                rel = match.group(1)
                if not (repo_root / rel).exists():
                    missing.append(f"{svc_name}: healthcheck={rel}")

    return missing


def test_compose_references_all_exist() -> None:
    missing = collect_missing_references()
    assert not missing, f"Missing local files referenced by compose.yaml: {missing}"
