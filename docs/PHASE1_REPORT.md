# Phase 1 report

Phase 1 resumed on 2026-10-22 after Docker Desktop's Linux engine became available. The first command was `docker version`; its Client and Server sections were present (Docker 29.6.2, Docker Desktop 4.85.0). The current capture is in `results/docker_version.txt` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) and `results/docker_version.json`. No Phase 2 work was started. `spikes/` was not modified. No git commit or push was made; no host JDK or WSL was used.

## Image preflight

The first resumed SeaweedFS manifest request returned `received unexpected HTTP status: 502 Bad Gateway`. A direct retry then succeeded, and the corrected `scripts/image_preflight.ps1` run reported exit code 0 for every planned reference. The final manifest evidence, including platform descriptors and command output, is in `docs/phase1_image_preflight.json`.

| Image | Final preflight |
|---|---|
| `apache/kafka:4.1.0` | Found; `linux/amd64` and `linux/arm64`. |
| `chrislusf/seaweedfs:4.48` | Found; `linux/amd64` and other published platforms. |
| `apache/iceberg-rest-fixture:1.9.2` | Found; `linux/amd64` and `linux/arm64`. |
| `python:3.12.8-slim` | Found; includes `linux/amd64`. |
| `apache/spark:3.5.6` | Found; `linux/amd64` and `linux/arm64`. |

The initial preflight error was transient; no reference is currently missing.

## Task status

| Task | Status | Verified result / failures and corrections | Time (script-recorded) |
|---|---|---|
| 1.1 Root Compose stack | Passed | `docker compose up -d` started Kafka, SeaweedFS, Iceberg REST, readiness and init. Readiness became healthy; init created bucket `warehouse` and topic `taxi.trips.raw` with 3 partitions and replication factor 1. `down` then `up -d` preserved the marker object and topic. `down -v` removed the marker and topic; the initializer recreated the bucket and topic. Evidence: `results/stack_persistence.json`. An early Compose attempt hit `Conflict. The container name "/de-platform-kafka-1" is already in use`; only the unstarted Created containers were removed before starting again. SeaweedFS initially exited with `fail to read /run/seaweed/s3.json : open /run/seaweed/s3.json: permission denied`; `scripts/render_s3_config.py` now sets the generated file mode to `0644`, and the service then started and passed readiness. | Not recorded by the verifier. |
| 1.2 Persistent Iceberg catalog | Passed | Spark wrote three rows to `phase1.default.catalog_persistence_smoke` via the REST catalog and SeaweedFS. After `docker compose down` and `up -d`, Spark read the same rows. Metadata is configured as SQLite at `/tmp/iceberg_catalog.db` on named volume `catalog-data`. Evidence: `results/catalog_persistence.json`. The first runner invocation passed a list of arguments through `bash -lc` and received Spark's usage output; it was corrected to pass one command string and the write/restart/read run passed. | Not recorded by the verifier. |
| 1.3 Replay producer | Passed | A standalone host invocation sent 100 rows from the real TLC Parquet to the live broker at 85.24 rows/second and wrote `results/producer_20261022T155055_582766000.json`. The run's exact arguments, elapsed time and sent count are in that file. | 1.173 seconds for the standalone run; 104.702 and 104.845 seconds per smoke pass. |
| 1.4 Tests | Passed earlier; not rerun | The completed unit test run remains `============================== 7 passed in 0.30s ==============================` in `results/pytest_summary.json`. The real-data fixture metadata is in `results/fixture_manifest.json`. | 0.30 seconds, from the saved pytest summary. |
| 1.5 End-to-end smoke | Passed | Two passes each sent 10,000 rows. Each pass had 10,000 unique IDs, and a deterministic 100-event sample matched the source Parquet row by row. The two event-ID sets were identical. Evidence: `results/phase1_smoke.json`; per-pass producer results are listed there. | 222.3518977 seconds. |
| Resource sampler | Passed | `scripts/phase1_smoke.py` now marks zero collected samples as failed and raises a nonzero error. The smoke collected 69 Docker stats samples. Peaks are recorded in `results/phase1_resource_peak.json`. | 222.3518977 seconds, the smoke interval. |
| 1.6 dbt path resolution | A — dbt-spark reads and writes Iceberg | The unchanged Phase 0 probe SQL was copied to a temporary project and read the seeded three-row table. With `materialized='table'` and `file_format='iceberg'`, dbt wrote `phase1.default.iceberg_probe` through the REST catalog; a separate Spark job read back all three rows. `dbt debug --debug` reported `All checks passed!`, and the Iceberg table run reported `PASS=1 WARN=0 ERROR=0`. The Thrift container remained running with `OOMKilled=false` and a 3 GiB memory limit. See `results/dbt_diagnostic.json`, `logs/dbt_phase1_debug.log` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `logs/dbt_phase1_run_debug.log` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `logs/dbt_phase1_iceberg_write_debug.log` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `logs/dbt.log` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), and `logs/spark_thrift_phase1.log` (omitted from this export; see `docs/PUBLISHING_NOTES.md`). The pinned Iceberg jars are on the Spark image classpath; Thrift exposes both REST catalog aliases and S3 path-style settings without the SQL extension. The default view materialization failed with `SHOW TABLE EXTENDED is not supported for v2 tables`; use Iceberg table materialization for this catalog. | Per-command durations are in `results/dbt_diagnostic.json`. |
| 1.7 Docs | Updated | This report and `docs/architecture.md` reflect the verified runs; `docs/DECISIONS.md` records outcome A with the command and log evidence. | Not recorded separately. |

## Diagnosis history and corrected failures

- SeaweedFS's first manifest request returned `received unexpected HTTP status: 502 Bad Gateway`; all five references passed the final direct manifest run. The preflight helper was changed to call `docker manifest inspect` directly so it records the actual CLI exit code.
- The first S3 config file was mode `0600`, unreadable by the SeaweedFS runtime user. The generated file is now `0644`; the container stayed running and the readiness probe passed after the change.
- The first catalog-persistence command was passed incorrectly through `bash -lc` and returned Spark's usage page. The runner now passes a single shell command string; the final Spark write and read succeeded across restart.
- Early dbt-spark model attempts failed with `NoClassDefFoundError: org/apache/spark/sql/catalyst/analysis/RewriteViewCommands$ResolvedIdent$` when the Iceberg SQL extension was enabled. With that extension omitted, an attempt then failed with `Cannot find catalog plugin class for catalog 'phase0': org.apache.iceberg.spark.SparkCatalog.` The final fix adds the exact Iceberg 1.9.2 runtime and AWS bundle jars to `/opt/spark/jars` in `infra/Dockerfile.spark`, and uses the Thrift server without the optional SQL extension. The source table read and dbt model then passed. Container inspect showed `OOMKilled=false`; memory pressure was not the cause.
- The default dbt view materialization against the v2 REST catalog failed with `SHOW TABLE EXTENDED is not supported for v2 tables.` Setting the temporary probe to `materialized='table', file_format='iceberg'` let dbt read the Phase 0 source and write an Iceberg table through the REST catalog; a separate Spark job read the rows back. This is the verified A route.
- The old Docker-gate failure in `results/docker_version.*` and `results/docker_desktop_status.json` was refreshed with the current successful Docker Server capture. The old zero-row producer result is explicitly marked `superseded_failed_attempt` and points to the later successful producer/smoke runs. `results/dbt_duckdb_iceberg.json` is marked `not_required` for this decision because TASK2 requires the DuckDB fallback only when dbt-spark cannot be made to work; its earlier Docker-gate failure remains noted in that file.

## Resource peaks

Phase 0's `docs/resource_peak.json` recorded per-container peak usage of catalog 159,593,267 bytes, Kafka 629,669,888 bytes, SeaweedFS 404,855,194 bytes and Spark 1,154,272,461 bytes; the peak simultaneous total was 2,249,510,093 bytes. During the Phase 1 smoke, `results/phase1_resource_peak.json` recorded catalog 140,404,326 bytes, Kafka 580,806,246 bytes, readiness 52,806,287 bytes and SeaweedFS 146,905,497 bytes. The sample strings and limits are in those result files.

## Component status

| Component | Status | Pinned version | Notes |
|---|---|---|---|
| Docker / Compose | Verified | Docker 29.6.2; Compose v5.3.1 | Server section present; current capture passed. |
| TLC dataset / fixture | Verified | PyArrow 25.0.0 | Producer used the real January 2024 Parquet; the 100-row test fixture remains recorded. |
| Kafka | Verified | `apache/kafka:4.1.0` | Topic init, persistence and two 10,000-row replays passed. |
| SeaweedFS | Verified | `chrislusf/seaweedfs:4.48` | S3 bucket/object marker persistence and Spark Iceberg I/O passed. |
| Iceberg REST catalog | Verified | `apache/iceberg-rest-fixture:1.9.2` | SQLite file-backed catalog table survived stack restart. |
| Replay producer | Verified | Python 3.12.8; PyArrow 25.0.0; kafka-python 2.2.15 | Standalone publish and deterministic smoke passed. |
| Spark / Thrift / Iceberg | Verified | Spark/PySpark 3.5.6; Iceberg 1.9.2; Scala 2.12 | Container-only; catalog read/write and live Thrift/dbt path passed. |
| dbt-spark | Verified (A) | dbt-spark 1.9.2; dbt-core 1.12.6 | Phase 0 probe passed against live Thrift and Iceberg REST catalog. |
| dbt-duckdb | Not required for this decision | dbt-duckdb 1.11.0; DuckDB 1.5.6 | Iceberg fallback was not run because option A passed; Phase 0 Parquet result remains separate. |
| Pytest | Passed earlier | pytest 8.4.2 | The recorded 7-test summary was not rerun. |

## Open issues

- The manifest registry returned a transient 502 on the first resumed SeaweedFS check; the final direct preflight passed all five references.
- dbt adapter/core versions are pinned and Iceberg table reads/writes work, but a regular dbt view materialization fails against the v2 REST catalog with `SHOW TABLE EXTENDED is not supported for v2 tables`; use an Iceberg table materialization. The Phase 0 `dbt-spark` version compatibility warning for dbt-core 1.12.6 remains relevant for upgrades.
- The Spark Thrift server now installs Iceberg jars directly in the derived image. Any change to Spark, Scala or Iceberg pins must rebuild and revalidate that classpath.
- The DuckDB Iceberg fallback was not tested because the required dbt-spark route passed; see `results/dbt_duckdb_iceberg.json`.
- Phase 2 and later work remain unstarted.
