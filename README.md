# Taxi lakehouse platform

This repository replays the official NYC TLC January 2024 yellow taxi Parquet through Kafka and Spark Structured Streaming into Iceberg, then uses dbt and Dagster to build and validate partitioned Silver, quarantine, Gold fact, and marts. The verified experiments demonstrate coordinate-based insert-only ingestion, deduplicating and windowed incremental models, a blocking quality gate, restart readiness, and reproducible evidence for one local month of data.

![Dagster asset graph](docs/images/dagster-asset-graph.png)
![Partition run checks](docs/images/dagster-partition-run-checks.png)
![Dagster partitions](docs/images/dagster-partitions.png)

## Architecture

```mermaid
flowchart LR
  TLC[NYC TLC Parquet] --> Replay[Replay producer]
  Replay --> Kafka[Kafka]
  Kafka --> Spark[Spark Structured Streaming]
  Spark --> Merge[Insert only Kafka coordinate merge]
  Merge --> Bronze[Iceberg Bronze]
  Spark --> Rejects[Iceberg rejects]
  Store[SeaweedFS object store] --- Bronze
  Store --- Rejects
  Catalog[Iceberg REST catalog] --- Bronze
  Catalog --- Rejects
  Bronze --> Thrift[Spark Thrift server]
  Thrift --> DBT[dbt Silver quarantine gold and marts]
  Dagster[Dagster orchestration] --> Replay
  Dagster --> Spark
  Dagster --> DBT
```

The expanded diagrams and layer guarantees are in [docs/architecture.md](docs/architecture.md). Measurements below use the source references and caveats in [docs/RESULTS.md](docs/RESULTS.md).

## What it does

- **Ingest:** a Python producer publishes deterministic JSON events to Kafka; Spark Structured Streaming validates contract fields and stores valid events in Iceberg Bronze and malformed records in rejects.
- **Lakehouse:** Iceberg uses SeaweedFS for object storage and a REST catalog. Bronze's insert-only `MERGE` keys on Kafka topic, partition, and offset.
- **Transform:** dbt builds window-aware Silver and quarantine tables, a Gold fact table, dimensions, and three marts. Silver deduplicates by `event_id`; Bronze preserves repeated IDs at distinct Kafka coordinates.
- **Orchestrate:** Dagster runs one partition at a time, waits for stream catch-up, runs dbt stages, and evaluates checks. The resumable runner supports four batches.
- **Quality gate:** `dq_gate` blocks the fact stage when configured checks breach; override requires a reason. Held-out default thresholds blocked 29/32 expected bad cases and 1/7 expected negatives. Proposed v2 blocked 32/32 bad cases but also all 7/7 expected negatives, so it was rejected and is not the default.
- **Restart safety:** Bronze waits for catalog, Kafka, and object-store readiness before starting Spark. The demonstrated outage was a controlled catalog outage, not a laptop sleep/wake event.

## Key results

Measured on one Windows laptop under Docker Desktop (Docker VM about 9.7 GiB, 8 vCPUs); single run unless a trial count is given; not production numbers. Environment evidence: `results/phase4_backfill_memory_summary.json` (`docker_vm_mem_total_bytes`) and `results/phase2_machine_spec.json` (`docker_engine_cpu_cores`).

| Result | Value | Caveat |
|---|---:|---|
| Full-month Bronze events | 2,964,624 | One January 2024 file replay. |
| Backfill partitions | 32 | One measured backfill; includes outliers. |
| Six-table baseline parity | Identical | Row counts and business-column checksums matched. |
| Held-out v1 gate | 29/32 expected blocks; 1/7 expected negatives blocked | 20,000-row samples; proposed v2 was rejected after false positives. |

See the full [results page](docs/RESULTS.md) for units, source JSON keys, and caveats on every result.

## Quickstart

**Quickstart status (2026-12-26, commit `368b473`):** Full uninterrupted fresh-clone run passed on commit `368b473` (Windows 11 `10.0.26300`, Docker Desktop `4.98.0` / Engine `29.9.2`, Docker VM `9.715 GiB`, 8 vCPUs, host Python `3.14.6` — all quickstart/download scripts ran cleanly on Python `3.14.6`, though CI tests Python `3.12` and containers run Python `3.12.8`; warm cache, single run on one laptop):
- **Fresh-clone run on `368b473` (warm cache, single run on one laptop):** `download_data.py` `22.274s`, `quickstart.py check` `2.648s`, `quickstart.py up` `44.651s`, `quickstart.py demo` `349.47s`, `quickstart.py verify` `1.263s` (all exit `0`).
- **Measured cold pip/image-build layers (Attempt 2, `up` total `99.84s` before the healthcheck failed):** `init`/`readiness`/`s3-config` `pip install` `36.4s` (image export `10.1s`); `dagster` `pip install` `67.2s` (image export `17.2s`). The `spark` image (`pyspark`/`iceberg` jars) and `dbt` lock layers were already cached during Attempts 1–2, so a completely uncached first build was not measured.
- **Peak container memory during `demo` (163 samples every 2 s, 0 errors):** `spark-thrift` `1,548.29`, `bronze-stream` `1,536.0`, `dagster-code` `785.4`, `kafka` `574.5`, `seaweedfs` `397.0`, `dagster-webserver` `150.2`, `dagster-daemon` `129.9`, `catalog` `169.6`, `readiness` `50.24` MiB.
- **What the demo proves:** fresh-catalog initialization (bucket, 3-partition Kafka topic, 5 Iceberg namespaces), reference seeds & dimensions (`12/12` checks), end-to-end replay & dbt build of `2024-01-15` (`77,033` distinct Bronze events = `77,032` Silver + `1` quarantine, `28/28` checks passed), idempotent `demo` rerun (`70.506s`, `SKIP 2024-01-15`, all counts unchanged), and `down`/`up` volume persistence (all 5 namespaces and row counts survived). See [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) for every issue fixed during the test.
- **Subsequent change (not yet fresh-clone rerun):** A later update to the Spark Thrift readiness probe in `scripts/quickstart.py up` (probing PyHive `SELECT 1` inside `dagster-code` instead of host TCP port `10000`) is covered by unit tests and export CI, and has **not yet been run from a fresh clone**. A post-publication check from a GitHub clone is planned.

Prerequisites: Docker Desktop running with at least **10 GiB** assigned to its VM, **Python 3.12**, and about **25 GB** free disk space.

```powershell
git clone https://github.com/<owner>/taxi-lakehouse-platform.git
Set-Location taxi-lakehouse-platform
python scripts/download_data.py
python scripts/quickstart.py check
python scripts/quickstart.py up
python scripts/quickstart.py demo
python scripts/quickstart.py verify
python scripts/quickstart.py down
```

What to expect:
- **Dagster UI:** `http://localhost:3000` (asset graph, partition runs, checks).
- **Durations:** warm-cache and partial cold layer durations measured on one Windows laptop are listed above.
- **`up`** copies `.env.example` to `.env` if missing, builds and starts the base, ingest, and orchestrate profiles, and waits until all required services are healthy and Dagster reports `taxi_pipeline` `LOADED`.
- **`demo`** materializes reference data and replays partition `2024-01-15` end to end.
- **`verify`** queries read-only counts for `2024-01-15` against `results/phase4_partition_counts.json` and checks Dagster asset check status.
- **`down`** stops containers without deleting volumes (use `down --volumes` only with confirmation to delete this project's own volumes).
- Any subcommand supports `--dry-run` (for example `python scripts/quickstart.py --dry-run up`).

**Windows note (Docker VM memory):** If `check` warns or fails on memory, create or edit `%USERPROFILE%\.wslconfig`:

```ini
[wsl2]
memory=10GB
```

Then run `wsl --shutdown` in PowerShell and restart Docker Desktop. If you hit common setup problems, see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) and the [GitHub setup and publication checklist](docs/GITHUB_SETUP.md).

## Repository layout

- `src/`: event contract, producer, and Spark streaming code.
- `infra/`, `compose.yaml`: container images and local services.
- `dagster/`: assets, checks, and jobs.
- `dbt/`: Iceberg models, tests, and quality thresholds.
- `scripts/`, `tests/`: operational tools and unit tests.
- `docs/`: architecture, runbooks, phase reports, source notes, and evidence summary.
- `results/`: compact JSON evidence. Large runtime samples are omitted; see [publishing notes](docs/PUBLISHING_NOTES.md).
- `spikes/`: Phase 0 feasibility experiments, described in [spikes/README.md](spikes/README.md).

## Design decisions worth knowing

- Bronze's insert-only merge uses Kafka coordinates so retrying an offset does not add another Bronze row. Repeated event IDs may still appear at new offsets; Silver deduplicates them.
- Windowed incremental dbt models constrain each partition run to its date window and support reruns without replay.
- Hard-rule violations go to quarantine. Flag-only conditions such as zero distance/passengers and negative amounts remain in accepted Silver rows.
- Quality thresholds were derived from the same 31 daily partitions they check, so in-sample zero false positives are by construction. Held-out results and rejected v2 are reported above.
- SeaweedFS is the selected local S3-compatible store. The project decision records that the prior MinIO image could not be pulled (`pull access denied`); SeaweedFS then passed the object API and catalog-backed Iceberg checks. This is a project choice, not a product comparison.

## Limitations

- Single-machine Docker Desktop, one month of one dataset replayed from a file; laptop measurements are not production numbers.
- Injection cases used 20,000-row samples, smaller than a full day. Thresholds were derived from the checked data. The blocked-gate Dagster demonstration ran in-process, not as the production job pointed at demo schemas.
- Bronze stores contract columns and drops unknown added source fields. The schema drift checker is not wired into Dagster.
- `readiness` uses `restart: unless-stopped` (verified on in-container `SIGINT`; note Docker treats `docker kill` as an explicit stop). Phase 6 crash-recovery experiments are not done.

## How it was built

AI coding agents worked from written briefs in [docs/process/agent-briefs/](docs/process/agent-briefs/) under the verification rules in [AGENTS.md](AGENTS.md). The human directed the design and reviewed results. Published numbers link to a result file and caveat.

## Data source and terms

Data is not included in this repository. Download it with `python scripts/download_data.py`; provenance and the [TLC trip record terms of use](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) are documented in [docs/DATA.md](docs/DATA.md).

## License

MIT. See [LICENSE](LICENSE).

## Roadmap

- Complete Phase 6 crash-recovery experiments.
- Wire source schema drift checks into Dagster before replay.
- Develop drift metrics more robust to skew and outliers.
