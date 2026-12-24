# Phase 4 partition backfill runbook

Run batches from a PowerShell window at the repository root. Docker Desktop must be running, the laptop must be plugged in and configured to stay awake, and the Compose base, ingest, transform, and orchestrate services must be up. Keep the Dagster run coordinator at `max_concurrent_runs: 1`. The runner checks Docker Server, at least 9 GiB of Docker VM memory, required containers, the loaded Dagster location, no queued/started runs, and serialized run configuration before each batch.

Start or restore the long-running stack services with (this names Spark Thrift directly and does not start the one-shot `dbt build` service):

```powershell
docker compose up -d kafka seaweedfs catalog readiness spark-thrift bronze-stream dagster-code dagster-webserver dagster-daemon
```

Check progress at any time:

```powershell
python scripts/phase4_backfill_runner.py --summary
```

Run one batch at a time, waiting for its summary before continuing:

```powershell
python scripts/phase4_backfill_runner.py --batch 1
python scripts/phase4_backfill_runner.py --batch 2
python scripts/phase4_backfill_runner.py --batch 3
python scripts/phase4_backfill_runner.py --batch 4
```

Batch 1 is January 31 through January 24; batch 2 is January 23 through January 16; batch 3 is `outliers` followed by January 15 through January 9; batch 4 is January 8 through January 1. The runner replays and runs the partitioned dbt assets and checks one partition at a time, using `DAGSTER_REPLAY_RATE_EVENTS_PER_SECOND` (default 4,000 events/s).

After each batch, paste back the complete 10-line console summary. Detailed run/check metadata is in `results/phase4_runner_state.json`, the batch record is `results/phase4_backfill_batch_N.json`, and memory samples are appended to `results/phase4_backfill_memory.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`).

If a partition fails, the runner records its Dagster run ID, status, duration, checks, counts and failure text, then stops. Resolve the reported error and run the same batch command again; verified completed partitions are skipped. If Docker stops, do not reset data: restart Docker Desktop, run the stack-up command above, confirm no queued or started Dagster runs remain, then resume the same batch. `--summary` reports recorded overall progress.

The runner does not reset data during normal batch execution. `--fresh` explicitly requests the table, checkpoint-volume and Kafka-topic reset sequence, then materializes the reference seeds and dimensions before partition work. It checks that Bronze is empty first; if Bronze has rows, the operator must explicitly add `--confirm-reset` to authorize the reset. Do not use either option for an ordinary resume.
