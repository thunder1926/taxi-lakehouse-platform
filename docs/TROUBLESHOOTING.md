# Troubleshooting

Problems actually encountered running this stack locally on Windows with Docker Desktop, and how each was resolved.

## Docker engine not running or pipe missing

**Symptom:** `docker version` returns only a `Client:` section, or errors with `open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified`.

**Fix:** Start Docker Desktop and wait until the engine reports healthy (`docker version` must show both `Client:` and `Server:`), then re-run `python scripts/quickstart.py check`.

## Docker VM memory too low

**Symptom:** `python scripts/quickstart.py check` warns (`7–9 GiB`) or fails (`< 7 GiB`), or Spark Thrift / Bronze stream hits memory pressure during backfills. Earlier whole-stack peak measurement reached 8,442.64 MiB under a ~9.7 GiB VM (`results/phase4_backfill_memory_summary.json`).

**Fix (Windows / WSL2 backend):** Add or update `%USERPROFILE%\.wslconfig`:

```ini
[wsl2]
memory=10GB
```

Then run `wsl --shutdown` in PowerShell, restart Docker Desktop, and verify with `docker info --format "{{.MemTotal}}"` (or `python scripts/quickstart.py check`).

## Laptop sleep causing stream restarts

**Symptom:** After Windows sleep/wake, `bronze-stream` repeatedly restarted with `UnknownHostException: catalog` while the catalog container was not yet reachable on Docker DNS (`results/phase4_stream_restart_diagnosis.json`).

**Mitigation already built in:** `bronze-stream` runs behind `infra/wait_for_dependencies.py`, which waits with capped exponential backoff (1–10 s, 600 s limit) for catalog DNS + HTTP 200 `/v1/config`, Kafka TCP, and SeaweedFS S3 TCP before launching Spark. If a container exits after wake without auto-restarting, confirm `restart: unless-stopped` is active on the service (`docker compose ps -a`). Note that `docker kill` is treated by Docker Engine as an explicit stop and intentionally does not trigger `unless-stopped`.

## Image build timeouts

**Symptom:** First-time image builds pull pinned base layers, Maven/Ivy Spark Kafka jars, and Python dependencies (`dbt`, `dagster`, `pyarrow`), which can exceed short shell timeouts on slow connections.

**Fix:** Allow up to ~10 minutes per initial build (`python scripts/quickstart.py --timeout-seconds 900 up`). Do not retry in a tight loop if a registry or PyPI request times out; check network access and re-run once connectivity recovers.

## Busy host ports

**Symptom:** `python scripts/quickstart.py check` reports a published port is busy (`3000`, `8181`, `8333`, `9092`, `9333`, or `10000`).

**Fix:** Check the holder printed by `check` (another Compose stack or local service). Stop the conflicting stack (`python scripts/quickstart.py down` in the other checkout, or stop the named container/process) before running `up`. Do **not** delete volumes unless you intend to wipe local data.

## Fresh-clone issues discovered and fixed (2026-12-25 to 2026-12-26)

- **`infra/Dockerfile.tools` missing `requirements-producer.txt` (fixed):** `up --build` failed with `No such file or directory: '/app/requirements-producer.txt'` because `requirements.txt` includes `-r requirements-producer.txt`. Fixed by copying `requirements-producer.txt` in `infra/Dockerfile.tools` and adding `--build-timeout-seconds` (default `2700s`) to `quickstart.py`.
- **Missing `/dbt/target/manifest.json` on first boot (fixed):** `dagster-code` failed with `DagsterDbtManifestNotFoundError: /dbt/target/manifest.json does not exist` because `dbt/target/` is gitignored. Fixed via `_ensure_dbt_manifest()` in `dagster/definitions.py` (runs `dbt parse` automatically when missing) and raising `dagster-code` healthcheck `start_period` to `60s`.
- **Windows CRLF checkout of `scripts/run_thriftserver.sh` (fixed):** `spark-thrift` restart-looped with exit 127 (`/usr/bin/env: 'bash\r': No such file or directory`). Fixed by adding `.gitattributes` (`*.sh text eol=lf`) and normalizing the script to LF.
- **Missing Iceberg namespaces on a brand-new catalog (fixed):** `quickstart.py demo` failed in `reference_seed_job` with `NoSuchNamespaceException: [SCHEMA_NOT_FOUND] The schema phase1.default cannot be found.` Fixed by adding idempotent Iceberg REST namespace creation (`default`, `bronze`, `staging`, `silver`, `gold`) to `scripts/init_stack.py` (HTTP 200/204 created, HTTP 409 already exists) with unit tests in `tests/test_init_stack.py`.
- **Docker engine restart bringing back stopped containers (environment):** During iteration, Docker Desktop's engine restarted and auto-started containers with `restart: unless-stopped` (causing busy ports on `check`). Re-stopping the conflicting stack resolved it.
- **`reference_data_job` manual `--select` collision with `dagster-dbt` (fixed):** `reference_data_job` first emitted unselected seed outputs (`DagsterInvariantViolationError`), and after splitting `--select` args left stray positional args because `dagster-dbt` already injects `--select` for subsetted jobs. Fixed by removing manual `--select` flags from `_run_dbt_assets()` in `dagster/definitions.py`.
- **Stale gRPC handle after restarting `dagster-code` (iteration shortcut only):** `dagster-webserver` returned HTTP 500 on `launchRun` immediately after `docker compose restart dagster-code`. Calling GraphQL `reloadRepositoryLocation` for `taxi_pipeline` resolved it.
- **Historical `results/phase4_runner_state.json` reused by `demo` (fixed):** Running `phase4_backfill_runner.py --only 2024-01-15` loaded the shipped historical Phase 4 state and printed `Done: 32 of 32 partitions`. Fixed by adding `--state-file` to `phase4_backfill_runner.py` and pointing `quickstart.py demo` at gitignored `results/.quickstart_runner_state.json` (now prints `Done: 1 of 32 partitions`).
- **Host TCP port `10000` probe returning ready too early after `down`/`up` (fixed in `quickstart.py`, not yet fresh-clone rerun):** Immediately after `quickstart.py up`, Spark Thrift threw `TTransportException: Could not connect` because Docker Desktop's proxy accepts host connections before Thrift finishes booting inside the container. Fixed by probing Thrift inside `dagster-code` via PyHive `SELECT 1`. Covered by unit tests and export CI; not yet re-run from a fresh clone (a post-publication check from a GitHub clone is planned).
- **Unused `producer` Compose service removed (2026-12-29):** The `producer` service under `profiles: [tools]` referenced a missing root `Dockerfile` and is unused by `scripts/quickstart.py` (replay runs in `dagster-code`). Removed from `compose.yaml`; offline check added in `tests/test_compose_references.py`.
