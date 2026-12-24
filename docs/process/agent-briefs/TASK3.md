# docs/process/agent-briefs/TASK3.md — Phase 2: bronze streaming ingestion (Kafka -> Spark Structured Streaming -> Iceberg)

## Context
Phase 1 is verified: root compose stack, persistent Iceberg REST catalog, deterministic replay producer, Spark/Thrift/Iceberg in containers, and dbt-spark option A. Pins: Kafka apache/kafka:4.1.0, chrislusf/seaweedfs:4.48, apache/iceberg-rest-fixture:1.9.2, Spark/PySpark 3.5.6, Iceberg 1.9.2, Scala 2.12, dbt-spark 1.9.2 / dbt-core 1.12.6. Details are in docs/DECISIONS.md and docs/PHASE1_REPORT.md.

Phase 2 builds the ingest core: a Spark Structured Streaming job that lands the Kafka topic `taxi.trips.raw` into an append-only Iceberg bronze table, with a rejects path, correctness invariants, a restart check, file-layout maintenance, and a throughput benchmark. No dbt models, no Dagster pipeline, and no schema-evolution or failure-injection experiments yet (those are Phases 3 to 6).

## Working rules (same as before)
1. Every number you report must come from a file produced by a script you ran. No estimates.
2. No stubs presented as finished. Label any stub in code and in the report.
3. Real NYC TLC data only (the producer already reads it). Hand-made malformed messages for the rejects test are allowed and must be labelled as test inputs.
4. No claim in any doc that did not actually happen.
5. No git commit or push. No secrets in committed files.
6. If something fails, record the exact error and what you tried, and continue with every task that does not depend on it. Record plan changes in docs/DECISIONS.md. Never change the plan silently.
7. Pin everything. Time-box any pull or install to about 10 minutes and report instead of looping.
8. Plain PowerShell only (no rtk). No host JDK. No WSL. Leave spikes/ untouched.
9. A sampler or measurement script that collects zero samples must fail loudly, never write a normal-looking file.

## Design decisions (already made; record them in DECISIONS.md with the reasoning)
- Bronze is append-only and keeps everything the stream received, including duplicate events and junk values. Deduplication by `event_id` and cleaning belong in silver (Phase 3). Bronze must be uniquely identified by Kafka coordinates (topic, partition, offset).
- Messages that cannot be parsed into the contract (invalid JSON, missing required fields, wrong types) must not crash the stream. They go to a separate rejects table with the raw payload and a reason.
- Results claims in this phase rest on invariants that scripts check, not on eyeballing counts.

## Tasks

### 2.0 Housekeeping
Re-run the full pytest suite now (Phase 1 changed 13 files after the last run) and save the output to results/pytest_summary.json. Re-run it again at the end of this phase.

### 2.1 Single-source schema contract
Define the event schema once (for example a JSON schema or Python module in src/contract/) and use it for both the producer's event mapping and the Spark parsing schema. Add a test that fails if the two ever disagree on field names or types. Keep `schema_version` in the contract so a v2 can be added later.

### 2.2 Bronze streaming job (src/spark/bronze_stream.py)
- Reads `taxi.trips.raw` with the Kafka source, parses the JSON value with the contract schema.
- Writes to the Iceberg table `bronze.taxi_trips_raw` in the REST catalog on the object store. Columns: all contract columns, plus `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, and `ingested_at`.
- Partitioning: default to `days(event_time)`. Report how many partitions the Jan 2024 data actually produces, including stray partitions from junk dates, and note any small-file effect. Change the default only with evidence.
- Config via env or CLI: trigger interval (default 10 seconds), `maxOffsetsPerTrigger`, checkpoint location, starting offsets.
- Checkpoint: put it on the object store if that works reliably; otherwise on a named volume. Either way it must survive `docker compose down` (no `-v`) and container recreation. Record which one you chose and why.
- Runs as a compose service (use a profile such as `ingest`) via spark-submit, with a memory limit and logging. `docker compose up -d` for the base stack must still work without the streaming job.

### 2.3 Rejects path
Rows that fail parsing go to `bronze.taxi_trips_rejects` with: raw payload, Kafka coordinates, `ingested_at`, and a reject reason. Write a small script (scripts/inject_malformed.py) that publishes a labelled set of malformed messages (invalid JSON, missing required field, wrong type, empty value). Verify the stream stays up and every injected message lands in rejects with a sensible reason, and none land in bronze.

### 2.4 Correctness verification (scripts/verify_bronze.py)
Run inside the Spark container. After a replay of N real rows (use N = 100,000 for this task), compute and save to results/phase2_bronze_verification.json:
- bronze row count equals the number of messages produced to the topic
- distinct (kafka_partition, kafka_offset) equals the row count (no duplicates, no gaps per partition)
- distinct `event_id` equals the row count when each event was sent once
- a random sample of 200 bronze rows matches the source Parquet row for row
- rejects count equals the number of injected malformed messages (from 2.3)
Then replay the same N rows a second time (same arguments) and record what happens: bronze should hold 2N rows with N distinct `event_id` values. This documents that deduplication happens in silver.

### 2.5 Restart check (basic; the timed failure experiments come in Phase 6)
During a replay, stop the streaming container gracefully (`docker stop`), start it again, let the replay finish, and re-run the 2.4 invariants. Save to results/phase2_restart_check.json. Do the same once with `docker kill`. State clearly in the file which kind of stop was used and whether the invariants held. If they did not hold, report that exactly; do not tune until it passes without recording what was wrong.

### 2.6 File layout maintenance
Streaming micro-batches create many small files. Measure before and after:
- data file count and average file size for `bronze.taxi_trips_raw` (from the Iceberg `files` metadata table)
- snapshot count
- time to run a fixed aggregate query (for example a count and sum grouped by event date), repeated three times
Run Iceberg `rewrite_data_files` (compaction) and `expire_snapshots`, then measure again. Save to results/phase2_compaction.json. Add a script (scripts/maintain_bronze.py) that runs both procedures, and note the settings used.

### 2.7 Throughput benchmark
Measure, with the producer and the streaming job both running, and save to results/phase2_throughput.json with the machine spec (CPU cores, RAM, Docker memory limit) from docs/env.md:
- sustained ingest rate in rows per second for at least three producer rates (find the saturation point; start around 1,000 events per second and raise it) using 100,000 rows per run
- one larger run of 1,000,000 rows at the best sustained rate
- end-to-end latency p50 and p95 (from `kafka_timestamp` to `ingested_at`)
- micro-batch duration and input rows per second from the streaming query progress data
- consumer lag over time, and which component saturates first (producer, Kafka, Spark, or object store); give the evidence
- peak memory per container for the whole stack including Spark, sampled during the large run (the Phase 1 sampler never covered Spark)
State in the file that these figures describe this laptop under Docker Desktop and are not production numbers.

### 2.8 Docs
- Update docs/architecture.md (built vs planned), docs/DECISIONS.md, and README.md (how to start the stack and the streaming job, how to run verification). No performance claims in the README yet; those get generated from the results files in Phase 7.
- docs/PHASE2_REPORT.md: per task, what worked, what failed (exact errors), time taken, go / no-go.

## Deliverables
src/contract/, src/spark/bronze_stream.py, scripts/inject_malformed.py, scripts/verify_bronze.py, scripts/maintain_bronze.py, compose changes, tests, results/phase2_*.json, docs/PHASE2_REPORT.md, updated docs.

## Stop condition
Stop after Phase 2. Do NOT start Phase 3. End your final message with: a table (component | status | pinned version | notes), the pytest summary line, a table of the 2.4 and 2.5 invariant results (pass or fail per check), the key numbers from 2.6 and 2.7, the paths of all results files, open issues, and anything you need from me.

## Roadmap (context only)
- Phase 3: dbt silver and gold models (table or incremental materialization only; views are unsupported on the v2 REST catalog) with tests
- Phase 4: Dagster partitioned assets, idempotent backfills
- Phase 5: data-quality checks with quarantine, schema evolution demo, lineage
- Phase 6: failure and recovery experiments with benchmark numbers
- Phase 7: CI, architecture diagram, README results table, publishing prep (secrets scan, replace dev credentials, LICENSE)
