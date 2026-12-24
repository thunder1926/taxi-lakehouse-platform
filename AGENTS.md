# AGENTS.md — rules for any coding agent working in this repo (Codex, Antigravity, others)

## Project
A portfolio data engineering project: NYC TLC taxi trips (real Parquet) replayed into Kafka, ingested by Spark Structured Streaming into Iceberg bronze tables on SeaweedFS (S3-compatible) with a REST catalog, transformed by dbt (dbt-spark via the Spark Thrift server) into silver, quarantine and gold, orchestrated by Dagster. The goal is a project that is reliable and provable: idempotent backfills, restart safety, data quality, with measured numbers. Everything runs under Docker Compose on a Windows laptop.

## Source of truth (read these before changing anything)
- docs/HANDOFF.md: current state, what is in progress, how to resume (create it if missing)
- docs/architecture.md: what is built vs planned
- docs/DECISIONS.md: pinned versions and every design decision, including workarounds
- the latest docs/PHASE*_REPORT.md and the docs/process/agent-briefs/TASK*.md brief you were given

## Handoff protocol
- Only one agent works in the repo at a time.
- At the start of a session, read docs/HANDOFF.md and `git log` / `git status`.
- At the end of a session, update docs/HANDOFF.md: what is done and verified, what is in progress or half-applied, what is next, the exact commands to resume, and open issues. Never leave half-applied work undocumented.

## Working rules
1. Every number you report must come from a file produced by a script you ran. No estimates, no remembered figures.
2. No stubs presented as finished. Label any stub in code and in the report.
3. Real NYC TLC data only. Hand-made rows are allowed only as labelled test fixtures.
4. No claim in any doc that did not actually happen.
5. If something fails, record the exact error and what you tried, and continue with every task that does not depend on it. Record plan changes in docs/DECISIONS.md. Never change the plan silently.
6. If a check fails, report it exactly. Do not tune until it passes without recording what was wrong.
7. No manual edits to table data to make a check pass.
8. A measurement script that collects zero samples must fail loudly.
9. Pin every image, jar, and Python package. Time-box any single pull or install to about 10 minutes and report instead of retrying in a loop.
10. dbt materializations are `table` or `incremental`, never `view` (views fail on the v2 REST catalog).
11. No Docker socket mounts into any container.
12. Do not use destructive resets (`docker compose down -v`, dropping tables, deleting volumes or the Kafka topic) unless the task explicitly says to, and record each reset.

## Environment
- Windows, plain PowerShell. No WSL, no host JDK. Spark, dbt and Dagster run in containers.
- Docker Desktop must already be running. Run `docker version` first; if the Server section is missing, stop and write only a short status note. Starting Docker is the user's job.
- Leave spikes/ untouched; it is the record of Phase 0.
- No secrets in committed files. Credentials come from a gitignored .env; keep .env.example current.

## Git
- Local commits are allowed only at phase boundaries the user has accepted, or when the user asks. Never push and never add a remote.
- Never commit .env, data/, dbt/target, logs/, or large generated files.

## Final report format
End each task with: a status table (component | status | pinned version | notes), the key numbers and invariant results asked for in the brief, the paths of all results files, the pytest summary line, open issues, and anything needed from the user.

## Environment note — checkpoint ownership

The `checkpoint-init` helper runs `chown -R 185:0 /checkpoints` as part of Compose initialization. This expected initialization is allowed: it changes no checkpoint contents and is a no-op for ownership when files already belong to the Spark image user/group. The helper is a dependency when Compose recreates services that depend on it.
