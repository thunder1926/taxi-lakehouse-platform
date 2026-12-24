# docs/process/agent-briefs/TASK2.md — Phase 1: project skeleton, one-command stack, persistent catalog, replay producer

## Context
Phase 0 is done and recorded in docs/PHASE0_REPORT.md and docs/DECISIONS.md. Pinned and validated there: Docker 29.6.2 / Compose v5.3.1, apache/kafka:4.1.0, chrislusf/seaweedfs:4.48, apache/iceberg-rest-fixture:1.9.2, Spark/PySpark 3.5.6 with Iceberg 1.9.2 (containerized), Dagster 1.13.26, dbt-duckdb 1.11.0 (Parquet only). dbt-spark 1.9.2 failed on a model run with "failed to connect" and is unresolved.

Phase 1 turns the spikes into a real project layout and builds the ingest side: a one-command stack, a catalog that survives restarts, and a deterministic replay producer. No Spark streaming job, no dbt models, and no Dagster pipeline yet.

## Working rules (same as Phase 0, restated)
1. Every number you report must come from a file produced by a script you ran. No estimates.
2. No stubs presented as finished. Label any stub in code and in the report.
3. Real NYC TLC data only. Small fixtures extracted from the real file for unit tests are fine, labelled as fixtures.
4. No claim in any doc that did not actually happen.
5. No git commit or push. No secrets in committed files; credentials come from a gitignored .env, with a .env.example.
6. If something fails, record the exact error and what you tried, and continue with every task that does not depend on it. Record plan changes in docs/DECISIONS.md. Never change the plan silently.
7. Pin every image, jar, and Python package. Time-box any single pull or install to about 10 minutes and report instead of looping.
8. Plain PowerShell only (no rtk). No host JDK. No WSL.
9. Leave spikes/ untouched as the record of Phase 0. New code goes in the new layout below. Copy from spikes/ when useful.

## Target layout
```
compose.yaml            # root stack, replaces spikes/compose.yaml for day-to-day use
.env.example
README.md               # minimal and honest; mark the project as work in progress
infra/                  # Dockerfiles, init scripts
src/producer/           # replay producer
tests/                  # pytest
scripts/                # helper scripts in Python so they run on any OS (no Makefile dependency)
results/                # small generated JSON result files (large outputs gitignored)
docs/
```

## Tasks

### 1.1 Root compose stack
- One `docker compose up -d` from the repo root starts Kafka, the object store, and the Iceberg catalog, with healthchecks and `depends_on: condition: service_healthy`.
- Idempotent init step (a one-shot container or script) that creates the bucket(s) and the Kafka topic `taxi.trips.raw` (3 partitions, replication 1; record the reason for the numbers). Running init twice must not fail.
- Keep the memory limits from Phase 0. Use named volumes for Kafka and the object store.
- No secrets hardcoded in compose.yaml; read them from .env.
- Verify and record: `docker compose down` then `up -d` keeps the Kafka topic and the bucket contents; `down -v` wipes them.

### 1.2 Persistent Iceberg catalog
The Phase 0 REST fixture used an in-memory SQLite catalog, so table metadata is lost when the container is recreated. That would make later recovery tests meaningless.
- Make the catalog persistent. First try pointing the fixture at a SQLite file on a named volume. If the fixture does not support that, choose another persistent catalog and justify it in DECISIONS.md.
- Verification script: create an Iceberg table with a few rows, run `docker compose down` (no `-v`), run `up -d`, read the table back, and confirm the rows are there. Save the result to results/catalog_persistence.json.
- Note in DECISIONS.md that the REST fixture is a test fixture and what the limitations are.

### 1.3 Replay producer (src/producer/)
Reads the TLC Parquet and publishes each trip to Kafka as a JSON event.
- Read with pyarrow in batches (`iter_batches`); never load the whole file into memory.
- Event fields: all source columns, plus `event_id` (deterministic: a hash of the source file name and row index, so the same replay always produces the same ids), `event_time` (the original pickup datetime, preserved), and `schema_version` (1). Design the mapping so a later `schema_version` 2 with an extra field can be added without rewriting the producer.
- Do NOT clean or fix bad rows. The raw TLC data contains junk (negative fares, impossible dates, nulls) and the cleaning belongs in the silver layer later.
- Controls via CLI args: `--rate` (events per second), `--max-rows`, `--start-row`, `--end-row`, and `--file`. The same arguments must produce the same events (deterministic and resumable).
- Document how timestamps and decimals are serialized (the TLC timestamps carry no timezone; say so).
- At the end, write a results file (results/producer_<timestamp>.json) with rows sent, elapsed time, achieved rate, and the arguments used.
- Runs both from the host (`python -m ...`) and from a container.

### 1.4 Tests
pytest tests for: deterministic event_id, row-to-event mapping (nulls, timestamps, decimals), rate limiter behavior, and start/end row slicing. Use a small fixture extracted from the real TLC file (about 100 rows), stored under tests/fixtures/ and labelled as a fixture.

### 1.5 End-to-end smoke test
Producer sends 10,000 real rows to Kafka. A script consumes the topic and verifies: message count is 10,000, unique event_ids is 10,000, and a row-by-row comparison of a random sample of 100 events against the source Parquet matches. Run the producer twice with the same arguments and confirm the event_ids are identical both times. Save the output to results/phase1_smoke.json.

### 1.6 dbt path resolution (time-boxed to about 2 hours of effort; stop when the box ends)
Goal: decide how dbt will read and write the Iceberg tables in Phase 3. Do not build models yet.
1. Diagnose dbt-spark. Capture `dbt run --debug` output, logs/dbt.log, and the Spark Thrift server logs (runtime logs are omitted from the public export; see `docs/PUBLISHING_NOTES.md`). Check, in order: the Thrift server starts with the same Iceberg catalog and S3 config as the Spark jobs; the server has enough memory and is not crashing under the memory limits; `connect_retries` and `connect_timeout` in profiles.yml; the Thrift/PyHive dependencies are the versions dbt-spark 1.9.2 requires. State the root cause if you find it.
2. If dbt-spark cannot be made to work in the time-box, test dbt-duckdb with DuckDB's Iceberg support against the bronze table through the REST catalog and the object store. Test read first, then write, and record exactly which operations work.
3. Write the outcome in DECISIONS.md as one of: (A) dbt-spark works on Iceberg, (B) dbt-duckdb can read Iceberg bronze (state what it can write), or (C) neither works, with a proposed alternative architecture for silver and gold. Include the evidence (commands and output) for the option chosen and the failure details for the others.

### 1.7 Docs
- docs/architecture.md: current design, marking each component as "built", "spiked", or "planned". Do not describe planned parts as done.
- docs/PHASE1_REPORT.md: per task, what worked, what failed (exact errors), time taken, go / no-go.
- Update docs/DECISIONS.md.
- Minimal README.md: what the project is, "work in progress", how to start the stack, how to run the producer. No performance claims.

## Deliverables
compose.yaml, .env.example, infra/, src/producer/, tests/, scripts/, results/*.json, docs/architecture.md, docs/PHASE1_REPORT.md, updated docs/DECISIONS.md, README.md.

## Stop condition
Stop after Phase 1. Do NOT start Phase 2. End your final message with: a table (component | status | pinned version | notes), the pytest summary line, the paths of the results files, the peak container memory figures from the Phase 0 resource check and from this phase's smoke run, open issues, and anything you need from me.

## Roadmap (context only)
- Phase 2: bronze streaming ingestion (Spark Structured Streaming to Iceberg), checkpointing, dedupe, partitioning, throughput measurement
- Phase 3: dbt silver and gold models with tests
- Phase 4: Dagster partitioned assets, idempotent backfills
- Phase 5: data-quality checks with quarantine, schema evolution demo, lineage
- Phase 6: failure and recovery experiments with benchmark numbers
- Phase 7: CI, architecture diagram, README results table, publishing prep (secrets scan, replace dev credentials, LICENSE)
