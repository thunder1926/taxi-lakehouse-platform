"""Create a source-only, single-history public export without changing this repository.

Run from PowerShell: python scripts/export_public.py --destination <export-directory>
The script reads Git's tracked and non-ignored untracked file lists and copies an
explicit allowlist. It never stages, commits, deletes, or modifies source files.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
from datetime import date
from pathlib import Path, PurePosixPath

MAX_BYTES = 1024 * 1024
EXPLICIT_SPIKE_NOISE = {
    "spikes/dbt-duckdb/.user.yml",
    "spikes/dbt-spark/.user.yml",
    "spikes/spark/runtime_info.json",
}
TASK_RE = re.compile(r"^TASK.*\.md$", re.IGNORECASE)
ABS_PATH_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]:\\[^\s`\"'<>|)]+")
TEXT_SUFFIXES = {".md", ".py", ".ps1", ".yml", ".yaml", ".toml", ".txt", ".json", ".sql", ".ini", ".cfg", ".sh"}
ROOT_FILES = {"README.md", "LICENSE", "AGENTS.md", "compose.yaml", ".env.example", ".gitignore", "pyproject.toml"}
ROOT_PREFIXES = ("src/", "infra/", "dagster/", "dbt/", "scripts/", "tests/", "docs/", "results/", ".github/", "spikes/")
LARGE_RESULT_NAMES = {
    "results/phase4_backfill_memory.jsonl",
    "results/phase2_backlog_drain.json",
    "results/phase4_backlog_drain_merge.json",
}


def git_paths(source: Path, args: list[str]) -> list[str]:
    raw = subprocess.run(["git", "-C", str(source), "ls-files", *args, "-z"], check=True, stdout=subprocess.PIPE).stdout
    return sorted({item.decode("utf-8", errors="surrogateescape").replace("\\", "/") for item in raw.split(b"\0") if item})


def in_scope(path: str) -> bool:
    return path in ROOT_FILES or (PurePosixPath(path).name.startswith("requirements") and PurePosixPath(path).suffix == ".txt") or any(path.startswith(prefix) for prefix in ROOT_PREFIXES) or TASK_RE.fullmatch(PurePosixPath(path).name) is not None


def exclusion(path: str, size: int, source_file: Path) -> tuple[str, str] | None:
    parts = set(PurePosixPath(path).parts)
    if path == ".env" or path.startswith(".env.") and path != ".env.example":
        return "local_environment", "local credentials/config are never exported"
    if path.startswith("data/"):
        return "raw_data", "NYC TLC data is downloaded separately and not redistributed"
    if path.startswith("logs/") or PurePosixPath(path).name == "derby.log":
        return "logs_and_runtime", "runtime logs are excluded"
    if "metastore_db" in parts or "spark-warehouse" in parts:
        return "metastore_and_warehouse", "generated Derby/Spark runtime state is excluded"
    if "__pycache__" in parts or ".pytest_cache" in parts or ".ruff_cache" in parts or path.endswith(".pyc"):
        return "caches", "generated Python/test/lint caches are excluded"
    if path.startswith("dbt/target/") or path == "dbt/target" or path.startswith("dbt/logs/") or path.startswith("dbt/dbt_packages/"):
        return "dbt_generated", "dbt targets, logs, and installed packages are regenerated"
    if path.endswith(".jsonl"):
        return "raw_jsonl_samples", "line-oriented runtime/sample data is excluded"
    if path in EXPLICIT_SPIKE_NOISE:
        return "spikes_generated_noise", "the Phase 7 tracked-file audit identified this as generated or user-specific"
    if path.startswith("spikes/") and ("target" in parts or "logs" in parts):
        return "spikes_generated_noise", "generated spike outputs are excluded"
    if path.startswith("spikes/"):
        try:
            if b"\0" in source_file.read_bytes()[:8192]:
                return "spikes_binary", "binary spike artifacts are excluded"
        except OSError:
            return "unreadable", "file could not be verified as source text"
    if size > MAX_BYTES:
        return "over_one_mib", "files larger than 1 MiB are excluded"
    if path == "results/phase7_export_manifest.json":
        return "export_manifest_self_reference", "manifest is written to the private source repository after export"
    if not in_scope(path):
        return "outside_explicit_include_roots", "not within the explicit public-export include list"
    if path.startswith("results/") and PurePosixPath(path).suffix.lower() != ".json":
        return "non_summary_result", "only small JSON summary/evidence files are included from results/"
    return None


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--manifest", type=Path)
    args = parser.parse_args()
    source = args.source.resolve()
    destination = args.destination.resolve()
    manifest_path = (args.manifest or source / "results" / "phase7_export_manifest.json").resolve()
    if destination.exists():
        raise SystemExit(f"Refusing to overwrite existing export directory: {destination}")
    if destination == source or source in destination.parents:
        raise SystemExit("Export destination must be outside the source repository")

    candidates = git_paths(source, ["--cached", "--others", "--exclude-standard"])
    ignored = git_paths(source, ["--others", "--ignored", "--exclude-standard"])
    exclusions: dict[str, list[dict[str, object]]] = {}
    included: list[dict[str, object]] = []
    moved: list[dict[str, str]] = []
    copied: dict[str, bytes] = {}
    for rel in candidates:
        src = source / Path(rel)
        if not src.is_file():
            exclusions.setdefault("not_a_file", []).append({"path": rel, "bytes": 0})
            continue
        size = src.stat().st_size
        reason = exclusion(rel, size, src)
        if reason:
            key, description = reason
            exclusions.setdefault(key, []).append({"path": rel, "bytes": size, "reason": description})
            continue
        dest_rel = f"docs/process/agent-briefs/{PurePosixPath(rel).name}" if TASK_RE.fullmatch(PurePosixPath(rel).name) and "/" not in rel else rel
        data = src.read_bytes()
        if PurePosixPath(rel).suffix.lower() in TEXT_SUFFIXES or PurePosixPath(rel).name in {".gitignore", ".env.example"}:
            text = data.decode("utf-8", errors="replace")
            if TASK_RE.fullmatch(PurePosixPath(rel).name):
                moved.append({"from": rel, "to": dest_rel})
            if rel != "scripts/export_public.py":
                text = text.replace("TASK*.md", "docs/process/agent-briefs/TASK*.md")
                for task in re.findall(r"(?<![A-Za-z0-9/_-])TASK[A-Za-z0-9_-]*\.md", text):
                    text = text.replace(task, f"docs/process/agent-briefs/{task}")
                text = ABS_PATH_RE.sub("<local path redacted>", text)
            data = text.encode("utf-8")
        copied[dest_rel] = data
        included.append({"path": dest_rel, "source_path": rel, "bytes": len(data)})

    ignored_entries = []
    for rel in ignored:
        src = source / Path(rel)
        size = src.stat().st_size if src.is_file() else 0
        ignored_entries.append({"path": rel, "bytes": size, "reason": "Git ignore rules exclude this untracked path"})
    exclusions["gitignored_untracked"] = ignored_entries

    for rel, content in {
        "spikes/README.md": """# Phase 0 feasibility spikes\n\n`dbt-duckdb/` demonstrated a Parquet-based dbt fallback on the real TLC file; it did not prove direct Iceberg support. `dbt-spark/` checked the Spark Thrift connection, while its model run could not use the Iceberg catalog plugin in that SQL session. `spark/` exercised local and S3-backed Spark/Iceberg batch access and a small checkpointed Kafka stream. These are historical feasibility experiments, not production assets. Generated targets, logs, caches, local user config, Derby files, and runtime metadata were omitted. See `docs/PHASE0_REPORT.md`.\n""",
        "docs/PUBLISHING_NOTES.md": """# Public export notes\n\nThis directory is a source-only export from the private working tree. The previous Git history is intentionally absent; it is intended to receive one initial commit titled `Initial public release` and no remote.\n\nThe export omits local `.env`, raw NYC TLC data, logs, caches, Derby/Spark runtime state, dbt targets/packages, generated spike files, every `.jsonl` raw sample, non-summary result captures, and all files over 1 MiB. Small JSON summaries and evidence are retained. Historical Markdown references to omitted evidence are annotated.\n\nNYC TLC data files are not included or redistributed. Download January 2024 trip Parquet and the zone lookup with `python scripts/download_data.py`; use `python scripts/download_data.py --check` to verify local hashes. See `docs/DATA.md` for official URLs, SHA-256 values, and terms.\n""",
    }.items():
        copied[rel] = content.encode("utf-8")
        included.append({"path": rel, "source_path": "(generated by export script)", "bytes": len(copied[rel])})

    public_handoff = """# Handoff — public source export\n\nThis directory is a clean source export from the private working tree. It has no inherited Git history or remote and is intended to have one initial commit titled `Initial public release`. No Compose stack was started from this export.\n\n## Fresh-clone commands\n\n```powershell\nCopy-Item .env.example .env\npython scripts/download_data.py\npython scripts/download_data.py --check\npython -m pytest -q tests\nruff check .\ndocker compose --env-file .env.example config -q\n```\n\nSee [README.md](../README.md) for stack and Dagster instructions and [PUBLISHING_NOTES.md](PUBLISHING_NOTES.md) for excluded artifacts and data-download details.\n\n## Remaining publication work\n\n- Review whether the README needs a clearer project diagram and first-run flow.\n- Repeat a fresh-clone test on a clean machine after publication.\n- Set GitHub repository description, topics, default branch, visibility, branch protection, and CI checks.\n- Review tracked spike and agent-brief content for public suitability.\n"""
    copied["docs/HANDOFF.md"] = public_handoff.encode("utf-8")
    for item in included:
        if item["path"] == "docs/HANDOFF.md":
            item["source_path"] = "(generated by export script)"
            item["bytes"] = len(copied["docs/HANDOFF.md"])
            break

    large_omitted = []
    for group in exclusions.values():
        for item in group:
            if item["path"] in LARGE_RESULT_NAMES:
                large_omitted.append({"path": item["path"], "bytes": item["bytes"], "contents": "raw memory samples or backlog-drain measurements; summary evidence retained"})

    excluded_result_paths = sorted({
        str(item["path"])
        for group in exclusions.values()
        for item in group
        if str(item["path"]).startswith("results/")
    })
    excluded_log_paths = sorted({
        str(item["path"])
        for group in exclusions.values()
        for item in group
        if str(item["path"]).startswith(("logs/", "dbt/logs/"))
    })
    for rel, data in list(copied.items()):
        if PurePosixPath(rel).suffix.lower() != ".md" or rel == "docs/PUBLISHING_NOTES.md":
            continue
        text = data.decode("utf-8", errors="replace")
        for missing in excluded_result_paths + excluded_log_paths:
            note = "omitted from this export; see `docs/PUBLISHING_NOTES.md`"
            link_pattern = re.compile(r"\\[([^\\]]+)\\]\\(" + re.escape(missing) + r"\\)")
            text = link_pattern.sub(lambda m: f"{m.group(1)} (`{missing}` {note})", text)
            text = text.replace(f"`{missing}`", f"`{missing}` ({note})")
        copied[rel] = text.encode("utf-8")
        for item in included:
            if item["path"] == rel:
                item["bytes"] = len(copied[rel])
                break

    for rel, data in copied.items():
        target = destination / Path(rel)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    manifest = {
        "status": "export_created",
        "date": date.today().isoformat(),
        "file_count": len(copied),
        "total_size_bytes": sum(len(data) for data in copied.values()),
        "included_files": included,
        "moved_task_briefs": moved,
        "large_files_omitted": large_omitted,
        "exclusion_rules": [
            {"rule": rule, "files_removed": files}
            for rule, files in sorted(exclusions.items())
        ],
        "notable_exclusion_rules": {
            "over_1_mib": "Any source file larger than 1 MiB is excluded.",
            "raw_jsonl": "All .jsonl files are excluded as raw/runtime samples.",
            "manifest": "The export manifest is written only to source results/ to avoid self-referential size accounting.",
            "tasks": "Root TASK*.md briefs are moved into docs/process/agent-briefs/.",
            "spikes": "Keep source spikes; exclude audit-flagged generated/noisy, cache, target/log, and binary files.",
        },
    }
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": manifest["status"], "file_count": manifest["file_count"], "total_size_bytes": manifest["total_size_bytes"], "moved_task_briefs": len(moved), "exclusion_categories": len(exclusions), "manifest": str(manifest_path)}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
