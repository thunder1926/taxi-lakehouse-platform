# Architecture diagrams

These diagrams describe the verified local stack. Component status and evidence are summarized in [architecture status table](#phase-4-completion-state-2026-11-23); schema evolution details and recommendations are in [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md).

## End-to-end flow

```mermaid
flowchart LR
  TLC[NYC TLC Parquet] --> Producer[Replay producer]
  Producer --> Kafka[Kafka topic]
  Kafka --> Stream[Spark Structured Streaming]
  Stream --> Merge[Insert only Kafka coordinate merge]
  Merge --> Bronze[Iceberg Bronze]
  Stream --> Rejects[Iceberg rejects]
  Bronze --> Storage[SeaweedFS object store]
  Rejects --> Storage
  Catalog[Iceberg REST catalog] --- Bronze
  Catalog --- Rejects
  Bronze --> Thrift[Spark Thrift server]
  Thrift --> Silver[dbt Silver and quarantine]
  Silver --> Gate[Dagster quality gate]
  Gate --> Gold[dbt Gold fact]
  Gold --> Marts[dbt marts]
  Dagster[Dagster orchestration] --> Producer
  Dagster --> Stream
  Dagster --> Silver
  Dagster --> Gate
  Dagster --> Gold
  Dagster --> Marts
```

## Per-partition run

```mermaid
flowchart TD
  A[Replay one partition] --> B[Wait for Bronze stream catch-up]
  B --> C[Run windowed dbt Silver stage]
  C --> D[Evaluate partition quality gate]
  D -->|pass or documented override| E[Run windowed fact model]
  D -->|blocked| F[Record blocked check and reasons]
  E --> G[Run Dagster checks]
```

## Medallion layers

```mermaid
flowchart LR
  Raw[Kafka events] --> Bronze[Bronze: valid contract rows and Kafka coordinates]
  Raw --> Rejects[Rejects: malformed payloads and reasons]
  Bronze --> Silver[Silver: one row per event ID after deduplication]
  Silver --> Quarantine[Quarantine: rows violating hard rules]
  Silver --> Fact[Gold fact: accepted rows with dimensions]
  Fact --> Marts[Marts: aggregate reporting tables]
```

The insert-only merge writes Bronze and guarantees one stored row per Kafka coordinate; repeated event IDs may occur at different coordinates. Silver deduplicates by event ID. Hard-rule failures are routed to quarantine; flag-only observations remain in accepted Silver rows. Gold fact depends on the quality gate. Marts aggregate fact rows and omit partitions that never reach fact.

## Phase 7c-1 public presentation — prepared (2026-12-16)

The export README, generated evidence page, three Mermaid diagrams, GitHub setup instructions, and relative-link test are prepared. All three diagrams rendered successfully with the pinned Mermaid CLI image; see `results/phase7_mermaid_validation.json`. Results-page values are generated from retained JSON evidence and independently verified. Fresh-clone setup, screenshot capture, and GitHub push remain owner tasks.


---

# Architecture status

## Phase 7 publication preparation — complete

A separate public export is prepared as a one-commit repository; the private history was not rewritten. This export includes the generated results page, diagrams, GitHub setup instructions and CI link test. Fresh-clone setup, screenshots and GitHub publication remain owner tasks.

## Phase 5 complete — 2026-12-13

Phase 5 metrics, thresholds, gate, injection/held-out validation, and schema-drift investigation are complete for the verified scope. `scripts/check_source_schema.py` is implemented and tested but is not wired into Dagster. The January 2025 source's added field is preserved by producer JSON but dropped by the fixed Spark Bronze projection; demo dbt schema-setting behavior is documented in `docs/SCHEMA_EVOLUTION.md`. General source schema evolution is not implemented. Evidence: `results/phase5_schema_diff_2024_vs_2025.json`, `results/phase5_schema_evolution_demo.json`, and `results/phase5_schema_evolution_real_data_check.json`.

## Phase 4 completion state — 2026-11-23

**Phase 4 is complete.** The verified backfill and parity are recorded in `results/phase4_delivery_audit.json`.

| Component | Status | Verified state / evidence |
|---|---|---|
| Dagster full partition backfill | built and verified | Runner state and Dagster audit both show 32/32 partition runs SUCCESS with all checks passing. State order is reverse chronological, with `outliers` between `2024-01-16` and `2024-01-15`. See `results/phase4_runner_state.json`, `results/phase4_backfill_state_audit.json`, and `results/phase4_full_backfill.json`. |
| Six modeled tables | parity verified | Row counts, business column lists, and order-independent `xxhash64` sums match `results/phase4_baseline.json` after the backfill and after rerun, duplicate replay, and failure-retry experiments. See `results/phase4_full_backfill.json` and `results/phase4_final_baseline_parity.json`. |
| Bronze duplicate handling | verified | Replaying partition `2024-01-15` added 77,033 Kafka-coordinate rows while distinct event IDs remained unchanged; silver, quarantine, and fact stayed identical. See `results/phase4_partition_replay_dupes.json`. |
| Dagster lineage exports | exported | GraphQL reports the `taxi_pipeline` location LOADED with 18 assets and no spike/probe assets. Per-partition and marts materialization metadata is exported in `results/phase4_partition_metadata.json`. |
| Runtime memory | measured | The backfill sampler collected 2,863 rows. Container memory sum stayed below the recorded Docker VM MemTotal. SeaweedFS anon increased early and then fluctuated at a higher level; the exact series and per-batch sampling intervals are in `results/phase4_backfill_memory_summary.json`. |
| Remaining work | planned | Future phases should use the recorded host pytest environment (Windows host, Python version in `results/phase4_pytest.json`) and address the Phase 4 sampler intervals outside target cadence in batches 1 and 3. Schema-evolution recommendations remain unimplemented. |

Phase 1 provides a local, containerized replay path from the real NYC TLC Parquet file into Kafka, with a persistent Iceberg REST catalog and a working dbt-spark probe against Spark Thrift. The states below are based on Phase 1 runs recorded in `results/` and runtime logs under `logs/` (not included in this export; see `docs/PUBLISHING_NOTES.md`).

| Component | Status | Current design / evidence |
|---|---|---|
| NYC TLC source data | built | Official January 2024 yellow trip Parquet under `data/raw/`; the real-file fixture provenance is in `results/fixture_manifest.json`. |
| Replay producer | built and verified | `src/producer/` reads Arrow batches and emits deterministic versioned JSON events. Standalone broker delivery and the two-pass smoke passed; see `results/producer_20261022T155055_582766000.json` and `results/phase1_smoke.json`. |
| Kafka | built and verified | KRaft `apache/kafka:4.1.0`; init creates the 3-partition `taxi.trips.raw` topic idempotently. Topic persistence and smoke are verified in `results/stack_persistence.json` and `results/phase1_smoke.json`. |
| S3 object storage | built and verified | SeaweedFS `chrislusf/seaweedfs:4.48` uses named data/config volumes. Bucket creation and data persistence are verified in `results/stack_persistence.json`; the Spark Iceberg write/read is verified by catalog and dbt results. |
| Iceberg REST catalog | built and verified | `apache/iceberg-rest-fixture:1.9.2` uses a file-backed SQLite JDBC catalog on `catalog-data`. The three-row table survived `down`/`up`; see `results/catalog_persistence.json`. |
| Root one-command stack and initializer | built and verified | `docker compose up -d` starts the services, aggregate readiness becomes healthy, and `scripts/init_stack.py` creates the bucket and topic. Persistence and volume wipe/recreation are captured in `results/stack_persistence.json`. |
| Spark / Iceberg | built and verified | The official `apache/spark:3.5.6` base has PySpark 3.5.6 / Py4J 0.10.9.7 and the pinned Iceberg 1.9.2 runtime/AWS bundle in the container image. Container Spark wrote and read through REST and SeaweedFS. No host JDK was installed. |
| Spark Thrift / dbt-spark | built and verified (A) | The live Thrift service uses the REST/S3 settings. The unchanged Phase 0 probe SQL was tested from a temporary dbt project; `dbt debug --debug` passed, and an Iceberg table materialization read the probe source and wrote `phase1.default.iceberg_probe`. A separate Spark read returned the three expected rows. The default view materialization is unsupported by the v2 REST catalog (`SHOW TABLE EXTENDED is not supported for v2 tables`); table materialization is the verified path. Evidence is in `results/dbt_diagnostic.json` and the `logs/dbt_phase1_*` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) files. |
| dbt-duckdb Iceberg fallback | not required | TASK2 calls for this fallback only if dbt-spark cannot be made to work. It was not run after the Phase 0 probe passed through dbt-spark. Phase 0's Parquet dbt-duckdb result remains in its existing logs. |
| Pytest suite | built and passed | The Phase 2 final run reports `8 passed in 0.41s` in `results/pytest_summary.json`. |

## Phase 2 status

| Component | Status | Current design / evidence |
|---|---|---|
| Event schema contract | built and verified | `src/contract/event_schema.py` is shared by producer mapping and Spark parsing; `tests/test_contract_schema.py` checks field names and types. |
| Spark Structured Streaming | built and verified | Spark 3.5.6 consumes `taxi.trips.raw` and writes Bronze rows with Kafka coordinates and ingestion time. The named checkpoint volume survives stream container restarts; Phase 3 marker checks wait on committed offsets and verify Bronze by Kafka coordinate. |
| Bronze Iceberg table | built and verified | `phase1.bronze.taxi_trips_raw`, partitioned by `days(event_time)`, uses an insert-only MERGE on topic/partition/offset to prevent duplicate coordinates after checkpoint replay. Repeated event IDs at different coordinates remain in Bronze for staging deduplication. See the Phase 3 report and replay results. |
| Rejects table | built and verified after correction | Four labelled malformed cases (two attempts, eight coordinates) were found in rejects and absent from Bronze in `rejects_corrected`. Initial parse/reason failures and repairs remain visible in `results/phase2_bronze_verification.json` and `docs/PHASE2_REPORT.md`. |
| Iceberg file maintenance | built and verified | `rewrite_data_files` (128 MiB target) and `expire_snapshots` (retain latest) succeeded. File count changed from 181 to 27; query median changed from 2.563s to 0.698s in `results/phase2_compaction.json`. |
| Throughput benchmark | measured on this laptop | 100k runs at 1k/5k/10k/20k/40k offered rows/s passed Kafka offset-delta checks; the highest measured sustained rate was 2,696 rows/s at 20k offered, and the 40k offer fell to 1,876 rows/s. The best-offer million-row run passed at 3,725 rows/s end to end; p50/p95 latency was 4.648s/9.594s. Producer CPU was near one core at the high offers; repeat runs are needed to confirm the capacity boundary. See `results/phase2_throughput.json`, `results/phase2_saturation_probe_*.json`, and `results/phase2_latency.json`. |

## Phase 3 status

| Component | Status | Current design / evidence |
|---|---|---|
| dbt runtime | built and verified | dbt-core 1.12.6, dbt-spark 1.9.2, PyHive 0.7.0. A container-local `sitecustomize.py` patch fixes PyHive's empty DDL fetch handling needed by dbt unit tests. |
| Staging and quality rules | built and verified | `stg_trips` deterministically deduplicates on `event_id`; `trip_quality_rules` separates hard `rule_violations` from retained `quality_flags`. |
| Silver and quarantine | built and verified | Silver is an Iceberg incremental table; hard-rule failures go to the quarantine incremental table. Zero distance/passengers and negative monetary values are flags only. |
| Gold | built and verified | Four dimensions, `fact_trips`, and three marts use table/incremental materializations. The daily revenue mart aggregates using decimal types for stable repeated-build checksums. |
| dbt tests and replay | built and verified | Unit, generic, singular, no-input rebuild idempotency, and duplicate-replay checks passed. Evidence paths and counts are in `docs/PHASE3_REPORT.md`. |
| Dagster orchestration | built and verified | Phase 4 graph, partition job, marts job, checks, and resumable backfill runner are complete; the loaded repository exposes 18 asset keys. |

## Phase 4 status (complete)

| Component | Status | Current design / evidence |
|---|---|---|
| Business-column baseline | captured and verified | `results/phase4_baseline.json`: table row counts and xxhash64 business column sums strictly excluding ingestion metadata (`kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingested_at`). Silver: 2,964,489; Quarantine: 135; Fact: 2,964,489; Borough mart: 245; Hourly mart: 77,517; Top pickup mart: 310. |
| Gold dim_date | fixed and verified | `dim_date.sql` bounds the date spine to January 2024 using `pickup_month_start` and `pickup_month_end` project vars, reducing the table from 7,703 rows (~21-year span caused by outlier timestamps in `stg_trips`) to exactly 31 rows (`2024-01-01` to `2024-01-31`). `dbt build --select dim_date+` passed all 18 nodes. Downstream table row counts and business checksums match baseline. Evidence: `results/phase4_dim_date_fix.json`. |
| MERGE streaming benchmark | measured on this laptop | Three 1,000,000-row trials had total drain times of 243.169, 241.252, and 251.371 seconds. Their selected steady-state windows measured 5,059.092, 5,066.998, and 4,937.094 rows/s (median 5,059.092); the earlier append-based steady-state median was 4,950.163 rows/s. Raw batch samples are omitted. See `results/phase4_backlog_steady_state_summary.json`, the per-run `results/phase4_backlog_merge_count_run_*.json`, and earlier append summary `results/phase3_bottleneck_evidence.json`; details: `docs/PUBLISHING_NOTES.md`. |
| Full-month reload & layer rebuild | rebuilt and verified | Re-published 2,964,624 raw rows to 3-partition topic `taxi.trips.raw`, drained into Bronze via `bronze-stream` (insert-only MERGE), verified all bronze invariants (zero offset gaps, 2,964,624 rows, 200/200 source sample match). Backed up silver, quarantine, and fact to `backup_phase4`. Rebuilt all layers with `dbt build --full-refresh` (46 nodes passed). Computed post-rebuild checksums matching baseline across all tables (`all_checksums_match_baseline: True`). Dropped `backup_phase4`. Evidence: `results/phase4_full_month_reload.json`. |
| Memory headroom measurement | measured on this laptop | Docker Desktop VM has 7.65 GiB RAM allocated (8 vCPUs). Simultaneous peak memory measured across 68 samples during concurrent `bronze-stream` + `spark-thrift` + `dbt build`: spark-thrift 2.664 GiB, seaweedfs 1.452 GiB, kafka 0.956 GiB, bronze-stream 0.674 GiB, catalog 0.208 GiB, dbt 0.128 GiB, readiness 0.081 GiB. Upper bound peak sum is 6.163 GiB. Adding 0.5 GiB for Dagster totals 6.663 GiB, which fits within the 7.65 GiB Docker VM allocation (`fits_with_dagster: True`). No limit changes required. Evidence: `results/phase4_memory_headroom.json`. |
| Dagster orchestration platform | built and verified | Profile `orchestrate` deploys `dagster-code` (port 4000), `dagster-webserver` (UI on port 3000), `dagster-daemon`. Self-contained image built from the pinned `python:3.12.8-slim` base with `dbt/requirements.lock`, PyHive compatibility shim, producer dependencies, and no Docker socket mounts. Healthchecks on all three services pass; UI responds on `http://localhost:3000/server_info`. Instance storage on named volume `dagster-storage` survives compose down. Concurrency limited to `max_concurrent_runs: 1`. |
| Partition scheme | built and verified | Static partition scheme with 31 daily partitions (`2024-01-01` to `2024-01-31`) plus 1 `outliers` partition. Sum of partition row counts from source Parquet equals exactly 2,964,624 rows (2,964,606 daily + 18 outliers). Sets of physical row indices and event IDs are pairwise disjoint with zero overlap. Producer supports `--event-date` and `--outliers` while preserving row index and event_id. Evidence: `results/phase4_partition_counts.json`. |
| dbt windowing & default-path parity | built and verified | `stg_trips`, `trip_quality_rules`, `silver_trips`, `silver_trips_quarantine`, and `fact_trips` accept `window_start` and `window_end` variables (`window_start == 'outliers'` for outliers). Unwindowed default path verified via full dbt build and post-build checksums matching `results/phase4_baseline.json` with 100% parity across all 6 modeled tables. Evidence: `results/phase4_default_path_idempotency.json`. |
| Dagster asset graph & checks (Chunk 3) | built and verified | Dagster definitions in `dagster/definitions.py`: 2 source assets, 32-partition `bronze_replay` asset with retry policy, `stream_lag_check` on raw Bronze, static-partitioned dbt models (`--exclude test_type:unit` for window runs), unpartitioned marts depending on all 32 fact partitions, per-partition `partition_reconciliation_check` on Silver (`bronze == silver + quarantine == expected`), `partition_pipeline_job`, and `marts_job`. Verified via GraphQL (18 asset keys, 0 errors) in `results/phase4_code_location_check.json`. |
| Smoke test on live data (Chunk 3) | tested and verified | Replayed `2024-01-15`, `2024-01-16`, and `outliers` with `bronze-stream` active and no data resets. All runs succeeded: `2024-01-15` (77,033 rows published, reconciliation 77,032 silver + 1 quarantine = 77,033 bronze), `2024-01-16` (93,057 rows published, reconciliation 93,048 silver + 9 quarantine = 93,057 bronze), `outliers` (18 rows published, reconciliation 0 silver + 18 quarantine = 18 bronze). Marts materialized successfully. Whole-table counts and business checksums match `results/phase4_baseline.json` 100% across all 6 tables. Container memory sampled across 173 samples: peak spark-thrift 2,427.67 MiB, seaweedfs 1,522.69 MiB (anon 895.85 MiB, file 630.43 MiB), bronze-stream 1,514.93 MiB. Zero OOM kills, zero restarts. Evidence in `results/phase4_asset_smoke.json`. |




The measured rates describe this laptop under Docker Desktop, not production capacity. The saved CPU samples show no producer activity during drain; they do not establish a definitive resource limit.

The final clean-room and restart checks reset Bronze after the full-month dbt verification. The Phase 3 full-month layer counts describe the verified pre-reset build; current Bronze after the C checks is the reset clean-room/replay dataset, so rebuild the dbt layers from a full Bronze load before using them together.


## Phase 2b verification status

On 2026-10-25, the attempted Phase 2b continuation was blocked at `docker version`: the client selected `desktop-linux` but could not open `//./pipe/dockerDesktopLinuxEngine` (`The system cannot find the file specified`). The batch persistence change in `src/spark/bronze_stream.py` compiles, but input-row/offset parity is unverified at runtime. Clean replay, 2.4/2.5 invariant reruns, backlog drains, container CPU sampling, and Kafka OOM/restart inspection are also unverified. The old throughput values remain producer-offer/end-to-end measurements, not verified ingest capacity. See `docs/PHASE2_REPORT.md` and blocked-only outputs `results/phase2_clean_rerun.json` and `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`).

## Phase 2b verification update (2026-10-27)

The resumed Docker-backed clean replay passed all nine Bronze/reject invariants over 100,000 real rows plus four malformed messages; no manual repair was used. The persisted `foreachBatch` job's `numInputRows` matched Kafka offset deltas over 20 consecutive batches. Graceful stop and kill/restart both recovered and passed; the additional Compose checkpoint down/up marker timed out waiting for Spark progress and remains open (`results/phase2_restart_check.json`).

Three 1,000,000-row backlog-drain trials completed with exact Bronze counts. Steady-state windows excluded the first batch and the 30-row final partial trigger; saturated full batches were 49,998–49,999 offsets. Rates were 5,092.09, 4,950.16, and 4,753.42 rows/s (median 4,950.16). These are Docker Desktop laptop measurements, not production capacity claims. Kafka inspect after the runs found no OOM or restart; measured trial peak was 889 MiB / 1.5 GiB, and the previous Phase 2 peak was 1.36 GiB / 1.5 GiB. Keep the existing memory limit. See `docs/PHASE2_REPORT.md` and `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) for full evidence.


## Phase 5 data-quality gate (verified for this scope)

The Phase 5 graph adds a partitioned `staging/dq_partition_metrics` model and a blocking `dq_gate` asset check. dbt assets are split into reference, Silver/DQ, Gold fact, and marts selections so that a failed Silver-stage check can prevent the fact selection from materializing. `fact_trips` depends on the metrics partition to preserve this dependency edge. `dbt_gated_partition_job` is the dbt-only partition rerun path; it does not replay to Kafka. The versioned thresholds are derived from the 31 daily partitions in `results/phase5_dq_metrics_baseline.json`, with separate exact expectations for outliers. Because the thresholds use the same data they check, a clean baseline pass is by construction. Detection was measured on a separate 45-case demo using 20,000-row samples. V1 detected 24/31 expected blocks and the post-hoc v2 proposal 28/31; v2 is not the default and still missed all distance-scale cases.

The Silver/DQ and Gold Dagster ops rely on `dagster-dbt`'s built-in subsetted `--select` list (keeping `dbt build` inside each group; the blocking check and the explicit `fact_trips` dependency prevent Gold from running in the Silver/DQ op). The injected-data demonstration used a separate Dagster `execute_in_process` job because the production job has no per-run schema override; it called the same gate function and wrote only to `demo_*` schemas.

### Phase 5 verification evidence

The metrics export contains 32 partitions (31 daily plus outliers) and distributions for 41 metric columns. The generated threshold file contains exact count expectations for all partitions, 12 rate thresholds, and 4 drift thresholds. Dagster exposes 19 asset keys; the resolved gated job graph has a blocking asset-check dependency from `dq_gate` to the Gold fact op. The dbt-only gated runs for `2024-01-15` and `outliers` succeeded, each with 27/27 passing check evaluations. The six-table row-count and `xxhash64` business-column comparison is identical to `results/phase4_baseline.json`. See `results/phase5_gate_verification.json`.

## Fresh-clone quickstart status (2026-12-26, updated 2026-12-29)

| Component | Status | Notes |
|---|---|---|
| `scripts/init_stack.py` | built and verified (`368b473`) | Idempotently creates `warehouse` bucket, 3-partition `taxi.trips.raw` topic, and all 5 Iceberg REST namespaces (`default`, `bronze`, `staging`, `silver`, `gold`). |
| `src/spark/bronze_stream.py` | built and verified (`368b473`) | Creates `phase1.bronze.taxi_trips_raw` (partitioned by `days(event_time)`) and `phase1.bronze.taxi_trips_rejects` automatically on startup. |
| `dagster/definitions.py` | built and verified (`368b473`) | Auto-parses `/dbt/target/manifest.json` on first boot when absent; relies on `dagster-dbt` subset selection without manual `--select` collision. |
| `scripts/quickstart.py` | fresh-clone run on `368b473`; probe update CI-only | Full uninterrupted run on `368b473` (`download_data` `22.274s`, `check` `2.648s`, `up` `44.651s`, `demo` `349.47s`, `verify` `1.263s`; warm cache, single run on one laptop), rerun safety, `down`/`up` persistence, and scoped `down --volumes` passed. Later PyHive Thrift readiness probe update is covered by unit tests and export CI but has not yet been run from a fresh clone; a post-publication check from a GitHub clone is planned. |
| `compose.yaml` (`producer` removed) | fixed (`2026-12-29`) | Removed unused `producer` service (`tools` profile, missing root `Dockerfile`); replay runs inside `dagster-code`. Offline check enforced by `tests/test_compose_references.py`. |
