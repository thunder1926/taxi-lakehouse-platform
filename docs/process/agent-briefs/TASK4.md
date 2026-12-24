# docs/process/agent-briefs/TASK4.md — Phase 3: dbt silver and gold layers on Iceberg

## Context
Phases 0 to 2b are done and recorded in docs/. Bronze is an append-only Iceberg table (`bronze.taxi_trips_raw`, uniquely identified by Kafka coordinates, duplicates kept) with a rejects table, fed by a Spark Structured Streaming job. Verified: clean-room invariants, restart and kill checks, compaction, and a backlog-drain ingest rate of about 5,000 rows/s (median 4,950, three trials) on this laptop. dbt-spark 1.9.2 / dbt-core 1.12.6 works against Iceberg through the Spark Thrift server for TABLE materializations; the default VIEW materialization fails on the v2 REST catalog ("SHOW TABLE EXTENDED is not supported for v2 tables"). Details are in docs/DECISIONS.md.

Phase 3 builds the transformation layers: a staging step, silver (deduplicated, typed, validated), a quarantine table, and gold (dimensional model plus marts), with dbt tests. No Dagster pipeline yet (Phase 4), no schema-evolution or failure-injection experiments (Phases 5 and 6).

## Working rules (same as before)
1. Every number you report must come from a file produced by a script you ran. No estimates.
2. No stubs presented as finished. Label any stub in code and in the report.
3. Real NYC TLC data only. Hand-made rows for dbt unit tests are allowed and must be labelled as fixtures.
4. No claim in any doc that did not actually happen.
5. No git commit or push. No secrets in committed files.
6. If something fails, record the exact error and what you tried, and continue with every task that does not depend on it. Record plan changes in docs/DECISIONS.md. Never change the plan silently.
7. Pin everything. Time-box any pull or install to about 10 minutes.
8. Plain PowerShell only (no rtk). No host JDK. No WSL. Leave spikes/ untouched. No manual edits to table data to make a check pass.
9. A measurement script that collects zero samples must fail loudly.
10. Materializations must be `table` or `incremental` (never `view`). Verify that every config you use works on this catalog; do not assume.

## Tasks

### 3.0 Carry-over items from Phase 2b
a. Checkpoint down/up marker. The Compose checkpoint check (down then up with the ingest profile, then a one-row marker) timed out waiting for Spark progress to reach Kafka end offsets. It passed in Phase 2 before the persist/unpersist change, so treat it as a possible regression. Diagnose it; do not just raise the timeout. Check the streaming container logs, the checkpoint contents, how long Spark takes to start after recreation, and whether the marker row eventually lands in bronze if you wait longer. Time-box about 1 hour. Report one of: slow startup (state the measured startup time and fix the check's wait logic), a real checkpoint or job problem (state the root cause and fix it, then re-run the 2.4 and 2.5 invariants), or still unexplained (say so, with the evidence).
b. Bottleneck statement. From the CPU and progress samples already saved in results/phase2_backlog_drain.json (omitted from this export; see `docs/PUBLISHING_NOTES.md`), state which container or resource limited the 5,000 rows/s drain rate and give the evidence. Do not rerun the benchmark. If the data does not support a conclusion, say so.
c. Housekeeping. List stopped and leftover containers (`docker ps -a`), remove stopped one-shot containers (producer runs and similar) but NOT volumes, and record `docker system df` and free disk space on the project drive in results/phase3_docker_disk.json.

### 3.1 Load the full month into bronze
Reset bronze, rejects, the checkpoint volume and the Kafka topic. Publish the full January 2024 file (2,964,624 rows) with the stream stopped, then start the stream and let it drain (this reuses the backlog method). Run verify_bronze.py. Save to results/phase3_bronze_full_month.json: row count, drain time, and invariants. The malformed test set is not needed for this load.
After this load, stop the streaming job while dbt runs (to save memory), and record that choice.

### 3.2 dbt project skeleton
- Directory `dbt/` with its own dbt_project.yml, profiles.yml (no secrets; read connection details from env), pinned requirements.
- Run dbt in a container through a compose profile (for example `transform`): `docker compose --profile transform run --rm dbt build`. dbt connects to the Spark Thrift server. Configure defaults for all models: `file_format: iceberg`, and the verified settings from DECISIONS.md.
- Sources: bronze.taxi_trips_raw. Seed or load the taxi zone lookup CSV (265 rows) as a table; if dbt seeds do not work on Iceberg here, load it another way and record why.
- Add the payment type and rate code lookups as seeds, with values taken from the official TLC data dictionary. Cite the dictionary URL in docs and verify each value against it.

### 3.3 Profile the junk before writing rules
Using Spark SQL against bronze, produce results/phase3_junk_profile.json with counts for each candidate problem: null pickup or dropoff datetime, dropoff before pickup, trip duration over 24 hours, pickup datetime outside January 2024, negative fare_amount, negative total_amount, negative or zero trip_distance, absurd trip_distance (choose a threshold from the distribution and state it), null or zero passenger_count, location IDs null or missing from the zone table, and any other problem you find in the data. Base every rule threshold on this evidence.

### 3.4 Silver layer
Models (dbt names are suggestions):
1. `stg_trips`: all bronze rows, columns renamed and typed consistently, deduplicated by `event_id` (keep one row per event_id deterministically: for example the lowest Kafka partition then offset, and document the rule). Compute a list of validity rule violations per row (rule codes as an array or separate boolean columns).
2. `silver_trips` (incremental, merge on `event_id`): valid rows only.
3. `silver_trips_quarantine` (incremental, merge on `event_id`): invalid rows with the violated rule codes and the original values. Nothing is silently dropped.

Incremental design: choose how to find new bronze rows (for example an `ingested_at` or Kafka-offset watermark with an overlapping lookback window, relying on merge for idempotency). Explain the choice and its risk with late or out-of-order data in DECISIONS.md. Verify the `merge` incremental strategy actually works with Iceberg on dbt-spark 1.9.2; if it does not, record the error and use another verified strategy.

Rules and thresholds live in dbt vars or a single config macro, not scattered across models. Document every rule in docs/DATA_QUALITY_RULES.md with the profiled count it affects.

### 3.5 Gold layer
- Dimensions: `dim_zone` (from the lookup), `dim_date` (a date spine covering the data range, built without extra dbt packages unless justified), `dim_payment_type`, `dim_rate_code`.
- Fact: `fact_trips` (incremental, merge on `event_id`), with keys to the dimensions, measures (fare, tip, tolls, total, distance, duration minutes), derived `tip_pct` (guard against division by zero), and partitioned by pickup date.
- Marts (table materialization): `mart_daily_revenue_by_borough`, `mart_hourly_demand_by_zone`, `mart_top_pickup_zones_daily`.
- Describe each model in schema.yml with column descriptions.

### 3.6 Tests
- Generic dbt tests: unique and not_null on keys; accepted_values on payment type and rate code; relationships from fact to each dimension.
- A singular reconciliation test: distinct bronze event_ids = silver rows + quarantine rows (state the formula and any expected exceptions explicitly).
- dbt unit tests (dbt-core unit test feature) for the validity rules using small labelled fixtures, one case per rule plus a valid row.
- Run `dbt build` and save the run results summary to results/phase3_dbt_build.json (models, tests, pass/fail counts, per-model timing).

### 3.7 Idempotency and duplicate handling
1. Run `dbt build` a second time with no new data. Record row counts and a checksum per table (for example a hash aggregate over the key columns), and show they are identical to the first run. Save to results/phase3_idempotency.json.
2. Replay the same 100,000 events into bronze a second time (same arguments), run the stream, then `dbt build` again. Bronze gets duplicates; silver, quarantine and fact must not change in count or checksum. Record before and after. Save to results/phase3_duplicate_replay.json.

### 3.8 Results report and docs
- results/phase3_layer_counts.json: row counts per layer (bronze, deduplicated, silver, quarantine, fact) and per-rule violation counts, all from queries.
- Record peak container memory while dbt runs (including the Thrift server), sampled, with a loud failure on zero samples.
- Run `dbt docs generate` and confirm it completes. Keep generated output gitignored.
- Update docs/architecture.md (built vs planned), docs/DECISIONS.md, README.md (how to run the stream and dbt; no performance claims), and write docs/PHASE3_REPORT.md: per task, what worked, what failed (exact errors), time taken, go / no-go.
- Run pytest at the end.

## Deliverables
dbt/ project, compose changes, scripts, results/phase3_*.json, docs/DATA_QUALITY_RULES.md, docs/PHASE3_REPORT.md, updated docs.

## Stop condition
Stop after Phase 3. Do NOT start Phase 4. End your final message with: a table (component | status | pinned version | notes), the 3.0 findings (a, b, c) in a few lines each, the layer counts table with per-rule violation counts, the dbt build summary (models, tests, pass/fail), the idempotency and duplicate-replay results (identical or not, per table), peak memory, the pytest summary line, the results file paths, open issues, and anything you need from me.

## Roadmap (context only)
- Phase 4: Dagster partitioned assets, idempotent daily backfills across the pipeline
- Phase 5: data-quality checks with thresholds and alerting, schema evolution demo, lineage
- Phase 6: failure and recovery experiments with benchmark numbers
- Phase 7: CI, architecture diagram, README results table generated from results files, publishing prep (secrets scan, replace dev credentials, LICENSE)
