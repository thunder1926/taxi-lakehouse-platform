# Phase 4 report — 2026-11-16

## Result

**Go for Phase 4 data parity and the tested partition rerun/retry behavior. Do not infer that the replay CLI's result-file write is fixed. Phase 5 was not started.** Evidence and exact run IDs are in the linked result files below.

| Task | What worked / evidence | Failure or open point | Time recorded | Decision |
|---|---|---|---:|---|
| 4.0 baseline | Six-table count, business-column list, and `xxhash64` business checksum comparison uses `scripts/phase4_baseline.py` and `results/phase4_baseline.json`. | None in the backfill comparisons. | Baseline capture duration was not separately recorded. | Go |
| 4.1–4.4 deployment, partitioning, dbt windows, assets | Runner state plus GraphQL audit confirm 32 of 32 runs SUCCESS with all checks passing. Graph export confirms 18 assets, LOADED location, no load error, and no spike/probe assets. | None blocking Phase 4. | Prior task timings remain in the earlier result files. | Go |
| 4.5a full backfill | The user-run state order is Jan 31→Jan 16, `outliers`, Jan 15→Jan 1. All six tables match baseline. Bronze rows, distinct Kafka coordinates, and event IDs are 2,964,624; all three Kafka partitions have contiguous offsets; distinct event IDs equal Silver plus quarantine. Marts were materialized after the last partition. | None in the 4.5a comparison. | Wall time 5,930.919 seconds; per-partition duration range 105.833–253.476 seconds. | Go |
| 4.5b partition rerun | Two dbt-only runs for `2024-01-15` preserved whole-table row counts and checksums for silver, quarantine, and fact. | None observed. | 71.854 seconds and 74.910 seconds. | Go |
| 4.5c duplicate replay | Bronze increased by 77,033 rows and distinct Kafka coordinates; distinct event IDs did not increase. Silver, quarantine, and fact stayed identical. | Producer completed publishing, then failed writing its result JSON to the read-only workspace: `OSError: [Errno 30] Read-only file system: 'results/producer_20261115T162357_161104421.json'`. Broker offsets and Thrift counts verified the replay; it was not repeated. | dbt materialization took 85.358 seconds. Producer elapsed time was not recorded because its result-file write failed. | Go for data invariants; fix result path before reuse |
| 4.5d induced failure | The labeled hook produced one Dagster retry event after five seconds; that run and a separate dbt-only rerun succeeded. Final six-table comparison is identical to baseline. | Exact hook error is `RuntimeError: PHASE4_TEST_HOOK: induced one-time dbt failure for partition 2024-01-15`. | Injected run 109.558 seconds; rerun 81.169 seconds. | Go |
| 4.6 exports | Dagster GraphQL export contains asset keys/dependencies and 195 materialization records for 32 partitions plus marts. | None. | Recorded in `results/phase4_partition_metadata.json`. | Go |
| 4.7 docs/tests | README, architecture, decisions, handoff, this report, and self-contained audit-helper tests were updated. Final pytest passed. | First pytest run had `KeyError: 'partition_count'` in a result-reading test; the audit schema uses `state_partition_count`. That assertion was corrected, then the result-reading tests were replaced with self-contained tests for the helpers used by audit scripts so CI does not depend on local result files. Sampler intervals exceeded the 1.5–3.0 second window in batches 1 and 3. | Final pytest: 40 passed in 0.69s; the test wrapper took 3.035 seconds. | Go with sampler follow-up |

## Six-table parity

The first table is the 4.5a comparison. The second is the comparison after 4.5b, 4.5c, and 4.5d.

| Table | After backfill | After 4.5b–d |
|---|---|---|
| silver_trips | identical | identical |
| silver_trips_quarantine | identical | identical |
| fact_trips | identical | identical |
| mart_daily_revenue_by_borough | identical | identical |
| mart_hourly_demand_by_zone | identical | identical |
| mart_top_pickup_zones_daily | identical | identical |

## Memory and runtime

The Docker VM reported 10,430,873,600 bytes MemTotal. Summed sampled container usage peaked at 8,442.64 MiB, below the VM MemTotal. Post-run inspect reports `OOMKilled: false` for every container; `de-platform-bronze-stream-1` has `RestartCount: 9`, and the other containers have 0. Per-container peaks, SeaweedFS `anon`/`file`/`active_file`, per-partition anon values, sampling intervals, and all container states are in `results/phase4_backfill_memory_summary.json`. SeaweedFS anon rose sharply in the early partitions and then fluctuated around a higher level; it did not continue to rise steadily through all 32 partitions. The global interval distribution includes gaps between manually run batches; within-batch statistics are separately recorded. The two-second target was not strictly held in batches 1 and 3.

## Evidence files

- `results/phase4_backfill_state_audit.json`
- `results/phase4_full_backfill.json` and `results/phase4_full_backfill_failed_attempt.json`
- `results/phase4_backfill_baseline_actual.json`, `results/phase4_final_baseline_actual.json`
- `results/phase4_bronze_invariants.json`
- `results/phase4_marts_materialization.json`
- `results/phase4_partition_rerun.json`
- `results/phase4_partition_rerun_after_1.json`, `results/phase4_partition_rerun_after_2.json`
- `results/phase4_partition_replay_dupes.json`
- `results/phase4_partition_replay_dupes_before_bronze.json`, `results/phase4_partition_replay_dupes_after.json`
- `results/phase4_induced_failure.json`
- `results/phase4_final_baseline_actual.json`
- `results/phase4_final_baseline_parity.json`
- `results/phase4_backfill_memory_summary.json`
- `results/phase4_asset_graph.json`, `results/phase4_partition_metadata.json`
- `results/phase4_pytest.json`, `results/phase4_final_environment.json`
- `results/phase4_delivery_audit.json`

## Operational follow-up — 2026-11-23

- **Bronze stream restarts:** Phase 2b recorded RestartCount 0 for a different container ID (`04d4fa6c…`, `results/phase2_container_exit_state.json`); Phase 4 recorded 9 for the current container in `results/phase4_backfill_memory_summary.json`; current inspect reports 26. Docker retained 25 Nov. 23 `die` events, each exit code 1, with `UnknownHostException: catalog` in the preceding log. Windows wake records precede the five logged DNS-error episodes by 49–253 seconds. The full backfill batch windows contain zero such exception lines; the 32-run audit has no failed checks. Event history does not retain Nov. 14–16 die events, so the nine-count snapshot cannot be reconstructed event by event. Windows System and Application logs for that period have zero Docker service/application events (`logs/phase4_windows_engine_events_nov14_16.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`)). Evidence: `results/phase4_stream_restart_diagnosis.json`.
- **Producer output:** Result JSON defaults to `/tmp/results`, configurable by `PRODUCER_RESULT_DIR` and `--result-dir`. Failed result writes log a warning while preserving a successful `sent` status. The Dagster asset checks returned status and metadata; it does not read the producer JSON file. Clean scratch proof sent 18 outliers, exited 0, verified three offsets summed to 18, saved the result JSON, and deleted `taxi.trips.scratch`; it did not publish to raw. See `results/phase4_producer_scratch_topic.json` and `results/phase4_producer_scratch_topic_result.json`.
- **Stopped dbt one-shot:** The standalone `dbt build` exited 2 at `2026-11-14T07:06:29Z` after `Could not connect to any of [('172.19.0.10', 10000)]`, followed by `Runtime Error -> Database Error -> failed to connect`. Its logs were captured before removing the stopped container; the 32 Dagster partition runs are separately audited successful. Evidence: `results/phase4_stale_dbt_container.json` and `logs/phase4_standalone_dbt_timestamps.log` (omitted from this export; see `docs/PUBLISHING_NOTES.md`).
- **Runner:** Added `--skip-marts` and a final marts step that runs once only after all 32 partitions verify SUCCESS with passing checks. No backfill or runner invocation was performed in this task. Unit coverage was added.
- **Health:** `results/phase4_final_health_check.json` reports Docker Engine 29.9.2 / MemTotal 10,430,873,600 bytes, UI HTTP 200, repository LOADED with 18 asset keys, zero queued/started runs, all nine required services running, and all six read-only row counts matching the recorded values. Three failed query invocations and the successful correction are preserved in that result file.
- **Tests:** `45 passed in 0.57s` on the Windows host using Python 3.14.6 (`results/phase4_pytest.json`). No image rebuild or commit was made; Phase 5 was not started.

## Open issues

1. Docker event history for Nov. 14–16 is no longer retained, so the 9-restart Phase 4 snapshot cannot be mapped event by event. For Nov. 23, inspect reports 26 while the captured event file contains 25 die events; the counter and retained events do not reconcile.
2. The startup DNS failure for `catalog` remains uncorrected. A future change should gate Bronze startup on catalog readiness or add bounded connection retry; `src/spark/bronze_stream.py` was not changed.
3. The repository contains task briefs only through `docs/process/agent-briefs/TASK5.md`; a Phase 5 brief and its launch command are not present.



The bronze-stream wake-resilience change was verified on 2026-11-24. The old container had RestartCount 35 before it was replaced with the wait wrapper; during the controlled catalog outage, the replacement stayed running for 91.3 seconds, logged 14 dependency retries, and its RestartCount remained 0 before and after. After catalog was restored, the wrapper logged `dependencies ready after 101.1 seconds`; Spark logged `ResolveWriteToStream` and Kafka `AdminClientConfig` initialization, the existing checkpoint contained files, and the final container state was running with OOMKilled false. The first two proof harness attempts did not complete the outage window: attempt 1 treated the Spark stderr line `2026-11-14T08:39:35.707768348Z Ivy Default Cache set to: /tmp/spark-ivy/cache` as a terminating PowerShell error; attempt 2 stopped its measurement at 88.1 seconds and catalog was restored immediately after. The corrected third attempt passed. Evidence is in `results/phase5_stream_resilience.json` and the two preserved attempt files.
