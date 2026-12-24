# docs/process/agent-briefs/TASK.md — Phase 0: feasibility spikes for the lakehouse data platform

## Project
A portfolio-grade, end-to-end data engineering project that I will publish on GitHub for SWE / Data Engineer applications.

Default architecture (Phase 0 validates or changes it):

NYC TLC taxi data (real parquet) -> replay producer -> Kafka (KRaft) -> Spark Structured Streaming -> Iceberg bronze tables on MinIO -> dbt (silver / gold) -> Dagster orchestration, with data-quality checks, schema evolution, idempotent backfills, lineage, Docker Compose, CI, and a README with measured throughput and recovery numbers.

The value of this project is reliability and evidence, not the number of tools. One tool per layer, done properly.

## Machine and constraints
- Windows machine. Do NOT install WSL or Ubuntu.
- Downloads (winget, pacman) have stalled repeatedly on this machine. Time-box any single download or install to about 10 minutes with visible progress. If it stalls, stop and report instead of retrying in a loop.
- This brief assumes Docker Desktop with Compose. Check it first (task 0.1). If Docker is missing or does not work without installing WSL, STOP and report. Do not install WSL.

## Working rules
1. Every number you report must come from a file produced by a script you ran. No estimates, no remembered figures.
2. No stubs presented as finished work. If something is a stub, say so in the code and in the report.
3. Use the real NYC TLC data. No synthetic or invented data in place of it (small hand-made fixtures for unit tests are fine, labelled as fixtures).
4. Do not write any claim in docs that did not actually happen (reviews, tests, benchmarks, results).
5. Do not run git commit or git push. Do not commit secrets. Keep credentials in a .env that is gitignored, with a .env.example.
6. If a step fails, report the exact error and what you tried. If you change the plan, record the change and the reason in docs/DECISIONS.md. Never change it silently.
7. Pin versions of every image, jar, and Python package you end up using.

## Phase 0 tasks

### 0.1 Environment report
Record OS, CPU cores, RAM, free disk space on the project drive, `docker version`, `docker compose version`, Java version, Python version. Write to docs/env.md.
Gate: if Docker does not work, stop here and report.

### 0.2 Dataset
Download one month of NYC yellow taxi trip data (expected URL: https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet — verify it is reachable) and the taxi zone lookup CSV into data/raw/ (gitignored).
Write a script that prints row count, schema, null rate per column, and min/max pickup datetime. Save the output to docs/dataset_profile.md.

### 0.3 Kafka + MinIO + Iceberg catalog
Create a docker-compose spike with:
- Kafka, KRaft single node
- MinIO
- an Iceberg catalog (use the simplest option that works: REST catalog image, or JDBC, or Hadoop catalog; justify the choice)

Verify, with scripts: create a topic, produce and consume 10 messages, create a MinIO bucket.

### 0.4 Spark + Iceberg + MinIO
Using PySpark with pinned versions (make sure the Iceberg runtime jar matches the Spark and Scala versions):
1. Write a small Iceberg table to MinIO and read it back.
2. Run a Structured Streaming job that reads from the Kafka topic and appends to an Iceberg table, with a checkpoint location. Show rows landing.
Record the exact versions and jar coordinates that worked.

### 0.5 dbt adapter decision (time-boxed)
Try dbt-spark (via Spark Thrift server) against the Iceberg table. If it does not work within a reasonable time, try dbt-duckdb reading the Iceberg table or parquet. Run one trivial model and one dbt test in whichever works. Recommend one, with reasons and the failure details of the other.

### 0.6 Dagster spike
Install Dagster, define one asset that runs one of the spike scripts, start `dagster dev`, and confirm the asset graph renders. (Airflow is not planned; Dagster is chosen for its asset graph and lineage.)

### 0.7 Resource check
Run Kafka, MinIO, catalog, and Spark together. Capture peak memory with `docker stats`. Set memory limits in compose so the stack fits on this machine, and report whether it does.

### 0.8 Decisions and report
- docs/DECISIONS.md: table of chosen components and pinned versions, any deviation from the default architecture, and the reason for each.
- docs/PHASE0_REPORT.md: for each task, what worked, what failed (exact errors), time taken, and a go / no-go per component.

## Deliverables
spikes/ (scripts and compose files), docs/env.md, docs/dataset_profile.md, docs/DECISIONS.md, docs/PHASE0_REPORT.md, .gitignore, .env.example.

## Stop condition
Stop after Phase 0. Do NOT start Phase 1. End your final message with a table: component | status | pinned version | notes, then a list of open issues and anything you need from me.

## Roadmap (context only, do not build yet)
- Phase 1: repo skeleton, one-command `docker compose up`, replay producer (configurable rate, event-time preserved)
- Phase 2: bronze streaming ingestion to Iceberg, checkpointing, dedupe, partitioning, throughput measurement
- Phase 3: dbt silver and gold models (cleaned trips, fact_trips, dim_zone, dim_date, daily marts) with dbt tests
- Phase 4: Dagster partitioned assets and idempotent daily backfills (rerun a partition twice, prove identical row counts and checksums)
- Phase 5: data-quality checks with a quarantine table, schema evolution demo, lineage (Dagster asset graph and dbt docs)
- Phase 6: failure and recovery experiments (kill the streaming job mid-run, restart, prove no loss and no duplicates) with benchmark numbers in a results JSON
- Phase 7: CI (lint, unit tests, dbt compile and tests on a small sample, compose smoke test), architecture diagram, README with a results table generated from the results JSON, publishing prep (secrets scan, LICENSE)
