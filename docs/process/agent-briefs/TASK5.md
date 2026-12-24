# docs/process/agent-briefs/TASK5.md — Phase 4: Dagster orchestration, partitioned assets, idempotent backfills

## Context
Phases 0 to 3 are done and recorded in docs/. Verified so far: Kafka, SeaweedFS, Iceberg REST catalog, a Spark Structured Streaming job that writes bronze with an insert-only MERGE keyed by Kafka coordinates (it replaced append after a replayed batch produced 49,999 duplicate coordinates), a rejects table, dbt silver / quarantine / gold (12 models, 31 tests, 0 failed, 0 skipped), idempotent re-runs, and duplicate-replay immunity. Full-month numbers from Phase 3: bronze 2,964,624, silver 2,964,489, quarantine 135, fact 2,964,489. dbt runs through dbt-spark against the Spark Thrift server, with a PyHive shim in infra/dbt_patches/sitecustomize.py that is still needed (see DECISIONS.md).

Phase 4 puts the whole pipeline under Dagster: daily partitions that can be backfilled safely in any order, asset checks, lineage, and a proven answer to "what happens if I rerun or backfill?". The Spark stream stays a continuous compose service that Dagster observes; Dagster does not launch it. No schema-evolution demo (Phase 5), no kill-during-write experiments (Phase 6).

## Working rules (same as before)
1. Every number you report must come from a file produced by a script you ran. No estimates.
2. No stubs presented as finished. Label any stub in code and in the report.
3. Real NYC TLC data only. Hand-made rows are allowed only as labelled test fixtures.
4. No claim in any doc that did not actually happen.
5. No git commit or push. No secrets in committed files.
6. If something fails, record the exact error and what you tried, and continue with every task that does not depend on it. Record plan changes in docs/DECISIONS.md. Never change the plan silently.
7. Pin everything. Time-box any pull or install to about 10 minutes.
8. Plain PowerShell only (no rtk). No host JDK. No WSL. Leave spikes/ untouched. No manual edits to table data to make a check pass.
9. A measurement script that collects zero samples must fail loudly.
10. dbt materializations stay `table` or `incremental` (never `view`).
11. No Docker socket mounts into any container. Dagster must not control Docker.

## Tasks

### 4.0 Baseline and carry-over (do this first, in this order)
a. Baseline capture. Silver, quarantine, and fact still hold the full-month Phase 3 outputs even though bronze was reset by the Phase 3 invariant tests (bronze currently has 500,001 test rows). Before resetting anything, confirm the row counts (2,964,489 / 135 / 2,964,489) and compute a checksum over the BUSINESS columns only (exclude Kafka coordinates, ingested_at and any other ingestion metadata) for silver_trips, silver_trips_quarantine, and fact_trips, plus the marts' row counts and checksums. Save to results/phase4_baseline.json. This is the reference every backfill is compared against. Say exactly which columns each checksum covers.
b. Throughput on the final job. The Phase 2b drain benchmark (about 4,950 rows/s) was measured on the old append-based job. Re-run the three-trial 1,000,000-row backlog drain on the current insert-only MERGE job, same method as before, with per-container CPU sampling over the drain window only. Save to results/phase4_backlog_drain_merge.json (omitted from this export; see `docs/PUBLISHING_NOTES.md`) and state plainly how the numbers compare to the earlier append-based ones. Do not claim a bottleneck unless the CPU evidence supports it; "not determined" is acceptable.
c. Reload the full month into bronze (stream stopped while publishing, then drain), verify bronze invariants (rows, unique Kafka coordinates, no offset gaps), and save results/phase4_full_month_reload.json. Then rebuild dbt and confirm counts and business checksums match the baseline in 4.0a. If they do not match, stop and report exactly what differs.
d. dim_date. dim_date has 7,703 rows for one month of data. Find out why (likely a spine built from junk dates). Restrict the spine to a sensible documented range, adjust tests, and rebuild; confirm nothing downstream changes except dim_date.
e. Memory headroom. The Spark Thrift server peaked at 2.736 GiB against a 3 GiB limit. Record the Docker Desktop VM memory allocation (from `docker info`). Run the streaming job and the Thrift server together under a dbt build, sample total and per-container memory, and report whether the stack fits with Dagster added (Dagster webserver and daemon are small, budget about 0.5 GiB). If the limits need to change, change them with a recorded reason. If the whole stack cannot run at once, stop and report the options instead of working around it silently.

### 4.1 Dagster deployment
- New compose profile `orchestrate` with a Dagster webserver and daemon, instance storage on a named volume that survives `docker compose down` (no `-v`), UI on localhost:3000, healthchecks.
- One code-location image derived from the dbt image (it must include the PyHive shim), with Dagster 1.13.26 and the matching dagster-dbt, pyarrow, and kafka-python pins. Resolve and record the compatible versions.
- The producer code runs inside the Dagster code location as a Python function (import the project's producer), reading data/raw through a read-only mount. dbt runs inside the same image and reaches the Thrift server over the compose network.
- Config via env, no secrets in committed files. `docker compose --profile orchestrate up -d` from the repo root must bring it up.

### 4.2 Partition scheme and producer date filter
- Add `--event-date YYYY-MM-DD` and `--outliers` (rows whose pickup date is outside January 1 to 31, 2024) to the producer. event_id must not change (it stays derived from file name and row index, so a row has the same id however it is selected).
- Partitions: the 31 January days plus one outliers partition, so that together they reproduce all 2,964,624 rows with no overlap. Use whichever Dagster partition definition fits (for example a static partition set); record the choice and why in DECISIONS.md.
- Script that computes the expected row count per partition from the source Parquet; save results/phase4_partition_counts.json. Test that the partition counts sum to 2,964,624 and that the sets of event_ids do not overlap. Use these counts as the expected values in asset checks.

### 4.3 dbt windowing
Add `window_start` and `window_end` vars (event date, inclusive) to the staging, silver, quarantine, and fact models. When provided, a run processes only bronze rows whose event date falls in the window and merges them by event_id. When not provided, behavior must be exactly as in Phase 3. Prove the default path is unchanged by re-running the Phase 3 no-change idempotency check (counts and business checksums). Mention in DECISIONS.md how the outliers partition is expressed in the window logic.

### 4.4 Assets and checks
- Source asset for the taxi file and the zone lookup (observable or external, not materialized by Dagster).
- Partitioned asset `bronze_replay`: publishes that partition's events to Kafka, waits until the stream's committed offsets reach the Kafka end offsets, then checks that bronze holds at least the expected distinct event_ids for the partition. Attach metadata: rows published, producer rate, wait time.
- An observation or asset check for stream lag (committed offsets versus Kafka end offsets), so the UI shows whether bronze is caught up.
- The dbt project loaded as assets with dagster-dbt, partitioned with the same scheme and passing the window vars. dbt tests appear as asset checks.
- Unpartitioned mart assets that depend on all fact partitions.
- Per-partition reconciliation asset check: distinct bronze event_ids in the window equals silver plus quarantine rows in the window, and equals the expected count from 4.2.
- Retry policy on the dbt and replay steps. Row counts attached as materialization metadata.
- Jobs: one that runs replay then dbt for a partition, and one for the marts. Do not add a schedule or sensor just for show; if you add one, explain what it does for replayed history.

### 4.5 Backfill and idempotency experiments (reset bronze, silver, gold, topic, and checkpoint before 4.5a; no manual edits)
a. Full backfill, out of order. From empty state, run a Dagster backfill of all 32 partitions in reverse chronological order with the outliers partition run in the middle. Record wall time, per-partition durations, and final layer counts. Compare counts and business checksums with results/phase4_baseline.json and report identical or not, per table. Save results/phase4_full_backfill.json.
b. Partition rerun. Re-materialize one partition twice with no new data. Record whole-table counts and checksums before and after for silver, quarantine, and fact. Save results/phase4_partition_rerun.json.
c. Partition rerun after duplicate replay. Replay that partition's events into bronze again (bronze gets duplicates), then re-materialize it. Silver, quarantine, and fact must be unchanged in counts and checksums. Save results/phase4_partition_replay_dupes.json.
d. Induced failure. Make one partition fail partway through (for example stop the Thrift server while its dbt step runs, or use a clearly labelled test hook), let the retry policy and a rerun of failed partitions finish the job, and confirm the final state matches the baseline. Save results/phase4_induced_failure.json with the sequence of events and the final comparison.
If any comparison is not identical, report it exactly and do not tune until it passes without recording what was wrong.

### 4.6 Lineage and graph export
Export the asset graph (asset keys and dependencies) and the per-partition materialization metadata from Dagster's GraphQL API or event log into results/phase4_asset_graph.json and results/phase4_partition_metadata.json. Phase 7 will turn this into a diagram.

### 4.7 Tests and docs
- pytest: Dagster definitions load and expose the expected asset keys, the producer date filter (partitions union to the full file with no overlap), and the window logic where it can be unit tested.
- Update README.md (how to start the orchestrate profile, materialize a partition, run a backfill; no performance claims), docs/architecture.md (built vs planned), docs/DECISIONS.md, and write docs/PHASE4_REPORT.md: per task, what worked, what failed (exact errors), time taken, go / no-go.
- Run pytest at the end.

## Deliverables
dagster/ code location, compose changes, infra image, producer changes, dbt changes, scripts, results/phase4_*.json, docs/PHASE4_REPORT.md, updated docs.

## Stop condition
Stop after Phase 4. Do NOT start Phase 5. End your final message with: a table (component | status | pinned version | notes), the 4.0 findings (a to e) in a few lines each, the re-measured drain results with the median and how they compare to the append-based ones, the 4.5 comparison tables (identical or not, per table) for a to d, peak memory with the full stack, the pytest summary line, the results file paths, open issues, and anything you need from me.

## Roadmap (context only)
- Phase 5: data-quality thresholds that can block bad data from gold, an injected-bad-data demo, a schema-evolution demo (a field added mid-stream), lineage
- Phase 6: failure and recovery experiments, including killing the Spark job during the write window between the Iceberg commit and the checkpoint commit, with recovery times measured
- Phase 7: CI, architecture diagram, README results table generated from the results files, publishing prep (secrets scan, replace dev credentials, LICENSE, GitHub description and topics)
