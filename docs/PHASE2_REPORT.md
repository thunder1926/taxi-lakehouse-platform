# Phase 2 report

Phase 2 began after `docker version` returned Client and Server sections (Docker 29.6.2, Docker Desktop 4.85.0). Phase 2 is complete; Phase 3 was not started. No files under `spikes/` were changed. No git commit/push, host JDK installation, or WSL command was used.

## Task status

| Task | Status | Evidence / failure | Time |
|---|---|---|---|
| 2.0 Pytest | Passed | Final run: `============================== 8 passed in 0.41s ==============================`; `results/pytest_summary.json`. | 0.41 s. |
| 2.1 Shared contract | Passed | `src/contract/event_schema.py` supplies the event fields/types and schema version to the producer and Spark. `tests/test_contract_schema.py` checks names and types against the real fixture. | Not recorded. |
| 2.2 Streaming bronze | Passed | Structured Streaming appends Kafka records to the Iceberg bronze and rejects tables. It stores Kafka coordinates and ingestion time, reports query progress, uses `days(event_time)`, and checkpoints to named volume `de-platform_bronze-checkpoints`. Container recreation and resume passed. | Not recorded. |
| 2.2 Date partition profile | Passed | Script measured 2,964,624 source rows and 35 non-null day partitions: 31 January days and 4 outlier dates. See `results/phase2_event_date_partitions.json`. | Script does not record elapsed time. |
| 2.3 Rejects | Final corrected invariant passed; historical attempts failed | First check: 3 rejects for 4 inputs; injected coordinates found 3/4; invalid JSON reason was `missing_event_id`; wrong-type input was absent from rejects. After recording that failure, the parser was corrected to capture `_corrupt_record` and coalesce null validity to false. A retry passed. A combined check then failed on the original invalid JSON reason at partition 1, offset 132472 (`missing_event_id`, expected `invalid_json_or_contract`); that failure was recorded before a coordinate-specific correction. Final `rejects_corrected` passed for all 8 injected coordinates, 0 in Bronze, with expected reasons. The aggregate verifier file keeps its historical `status: failed` because it retains the failed attempts; see its `rejects_corrected` stage for the final pass. | Not recorded. |
| 2.4 Replay invariants | Passed | First 100,000-row replay: 100,000 rows and unique Kafka coordinates/event IDs, no per-partition gaps, 200/200 source matches. Same-argument second replay: 200,000 rows and coordinates, 100,000 distinct IDs, 200/200 source matches. See `results/phase2_bronze_verification.json`. | Producer durations are in the result files. |
| 2.5 Restart invariants | Passed | Graceful `docker stop` and `docker kill` during separate 100,000-row replays both passed the 2.4 checks. The ingest-profile down/up retained the checkpoint volume, recreated the stream container, and passed after a one-row resume marker. See `results/phase2_restart_check.json`. | Individual producer durations are in the result file. |
| 2.6 File maintenance | Passed | Before: 181 data files, 737,399-byte average, 106 snapshots, 2.563 s median aggregate query. After 128 MiB target rewrite and snapshot expiry retaining the latest snapshot: 27 files, 4,792,066-byte average, 1 snapshot, 0.698 s median query. See `results/phase2_compaction.json`. | 53.77 s, recorded by the script. |
| 2.7 Throughput and latency | Passed | 100k runs at requested 1k/5k/10k/20k/40k rows/s delivered 718/1,243/1,995/2,696/1,876 rows/s end to end. The highest measured offer was 20k; 40k was slower, while producer CPU stayed near one core, indicating producer CPU saturation in this laptop run. The required 1M run at the best measured offer (20k) passed with 1,000,000 producer rows and a matching Kafka offset delta; end-to-end rate was 3,725 rows/s. Latency: p50 4.648 s, p95 9.594 s. Its 80 memory samples peaked at Spark 1.963 GiB / 3 GiB, Kafka 1.36 GiB / 1.5 GiB, SeaweedFS 574.2 MiB / 1.5 GiB, and producer 118.1 MiB / 1 GiB. The best-offer run recorded 27 query progress events; trigger durations ranged from 703 to 5,263 ms and Spark-reported input rates from 204.8 to 9,968.4 rows/s. The separate 212-sample sweep recorded lag up to 31,321 messages and final catch-up at zero. Spark's per-batch `numInputRows` / `inputRowsPerSecond` were 2x Kafka offset deltas on captured batches (batch 189 reported 20,912 rows while its three partition offsets advanced by 10,456); delivered totals use Kafka offset deltas. Evidence: `results/phase2_throughput.json`, `results/phase2_saturation_probe_20000.json`, `results/phase2_saturation_probe_40000.json`, `results/phase2_saturation_probe_20000_1000000.json`, `results/phase2_query_progress.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), and `results/phase2_latency.json`. | Full producer and wall durations are in the result files. |
| 2.8 Documentation | Passed | README, architecture, decisions, and this report updated from generated results. | Not recorded. |

## Invariant results

| Invariant stage/check | Result | Exact failure or passing evidence |
|---|---|---|
| `first_replay` | Pass | 100,000 rows, unique coordinates and IDs, no offset gaps, 200 source matches. |
| `second_replay` | Pass | 200,000 rows and coordinates, 100,000 distinct IDs, 200 source matches. |
| `restart_graceful` | Pass | 300,000 rows after replay; uniqueness, gaps, IDs, and source sample passed. |
| `restart_kill` | Pass | 400,000 rows after replay; uniqueness, gaps, IDs, and source sample passed. |
| `checkpoint_compose_restart` | Pass | Volume survived down/up; container recreated; 400,002 rows and 100,002 distinct IDs after marker. |
| Initial `rejects` | Fail, recorded | `reject_count`: observed 3, expected 4; 3/4 injected records found. `invalid_json` was `missing_event_id`; wrong-type coordinate was not in rejects. |
| `rejects_retry` | Pass | Four retry records found in rejects, absent from Bronze, expected reasons. |
| Combined `rejects_final` | Fail, recorded | All 8 records found and absent from Bronze, but partition 1/offset 132472 had `missing_event_id`, expected `invalid_json_or_contract`. |
| `rejects_corrected` | Pass | All 8 injected coordinates present in rejects; none in Bronze; no reason mismatches. |
| 2.6 rewrite/expire | Pass | Both Iceberg procedures succeeded; before/after measurements are in `results/phase2_compaction.json`. |
| 2.7 large-run delivery | Pass | Producer sent 1,000,000 rows; Kafka end-offset delta was 1,000,000; Spark caught up before latency measurement. |

`results/phase2_bronze_verification.json` has top-level status `failed` because it intentionally retains the first failed reject attempts. The last corrected stage passes. No failed invariant was hidden or tuned before recording it.

## Additional implementation and runner errors

- Initial streaming table creation failed with `org.apache.iceberg.exceptions.ValidationException: Invalid source type string for transform: day`; `event_time` was changed to an Iceberg timestamp for `days(event_time)` partitioning.
- Initial checkpoint creation failed with `java.io.IOException: mkdir of file:/checkpoints/bronze failed`; an ingest-profile init service now assigns the named volume to the Spark user.
- Initial verifier import failed with `ModuleNotFoundError: No module named 'producer'`; the script now adds `/workspace/src` to its import path.
- Duplicate-stage aggregation initially treated `not_applicable` checks as failures. The aggregator was corrected and the 200,000-row stage rerun.
- Initial checkpoint verification rejected `checkpoint_compose_restart` with `verify_bronze.py: error: argument --stage: invalid choice: 'checkpoint_compose_restart'`; the stage was added and rerun successfully.
- A diagnostic inspection used `{{.State.RestartCount}}` and returned `template parsing error: ... map has no entry for key "RestartCount"`; status inspection was changed to `.State.Status`.
- A Kafka diagnostic used `auto_offset_reset="none"`; kafka-python rejected it. The probe now uses `earliest` and seeks to the recorded offsets.
- Initial rejects retry verification returned `verify_bronze.py: error: argument --stage: invalid choice: 'rejects_retry'`; the stage was added before rerunning.
- Reject backfill first returned `ModuleNotFoundError: No module named 'contract'`; the Spark job now adds `/workspace/src`.
- Backfill candidate construction initially used DataFrame attributes `candidates.partition` and `candidates.offset`, which collided with DataFrame attributes. It now uses qualified `F.col(...)` references.
- First backfill output reported `inserted_count: 1` but `inserted_coordinates: []` because it reevaluated the anti-join after append. The code materializes pending coordinates first; the idempotent verification records the present coordinate.
- First maintenance run failed while writing results with `TypeError: Object of type date is not JSON serializable`; aggregate dates are now converted with `isoformat()`.
- Next maintenance run reached Iceberg procedure execution and failed with `[PARSE_SYNTAX_ERROR] Syntax error at or near 'CALL'.(line 1, pos 0)`. `scripts/run_spark_job.ps1` now loads `IcebergSparkSessionExtensions`; rewrite and expire then passed.
- The first two benchmark processes overlapped and wrote to the same progress/result paths. Those partial figures were discarded, both benchmark producer containers were stopped, and one serialized run was performed. No exception text was emitted for the discarded attempt; it was invalidated because the samples overlapped. The benchmark now computes delivered rows from Kafka start/end offsets rather than summing overlapping progress events.
- A diagnostic PowerShell formatting command had a local parser error during result inspection; it did not execute a task or alter data, and the query was rerun successfully.

## Environment and decision

The machine script recorded 8 logical CPU cores, 16,952,647,680 bytes host RAM, and 8,214,212,608 bytes Docker Engine memory. In the 80-sample best-offer million-row run, Spark peaked at 1.963 GiB, Kafka at 1.36 GiB, SeaweedFS at 574.2 MiB, and the producer at 118.1 MiB. The separate 212-sample baseline sweep recorded maximum lag of 31,321 messages; final catch-up reached zero before latency measurement. The 20k offered rate produced the highest measured end-to-end rate; 40k was lower, with the producer near one CPU. Spark's per-batch row-rate metric disagrees with Kafka offset deltas by a factor of two on captured batches, so it is retained as raw Spark telemetry and delivered throughput uses verified Kafka offsets. Repeat runs are still needed before treating the local 20k point as a stable capacity boundary. These are laptop measurements under Docker Desktop, not production capacity figures.

**Go/no-go:** Go for the Phase 2 bronze ingestion core and its verified replay/restart/reject behavior. File maintenance and a million-row benchmark completed. Do not treat the measured laptop performance as a production sizing result. Phase 3 remains unstarted.

## Phase 2b continuation (2026-10-25)

This continuation did not pass the Docker gate. `docker version` returned the Docker 29.6.2 client and context `desktop-linux`, then failed with:

```text
failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine; check if the path is correct and if the daemon is running: open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified.
```

No Phase 2b data-plane tasks ran. `results/phase2_clean_rerun.json` and `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) have top-level `status: blocked`, include this exact gate output, and contain no measured run data. The machine spec copied into the drain result is the previously captured `results/phase2_machine_spec.json`, not a new measurement.

### Rejects defect and clean rerun status

The original malformed-message run lost one of four rejects: invalid JSON was not captured as corrupt input and a wrong-type `schema_version` produced a nullable validity expression that Spark filtered out. In the subsequent retry, all four retry coordinates were rejected, but the original invalid-JSON coordinate at partition 1, offset 132472 was labeled `missing_event_id` instead of `invalid_json_or_contract`. The code fix in the final stream parser captures `_corrupt_record` and coalesces nullable validity to false; the reason classifier then labels malformed JSON as `invalid_json_or_contract`.

The earlier data was repaired manually, not by pipeline replay: the wrong-type record was restored by an idempotent coordinate-based Iceberg backfill (the first backfill output listed `inserted_count: 1` but omitted the coordinate due to reevaluating the anti-join after append; a follow-up materialized pending coordinates and verified the record); the invalid-JSON reason was changed at that exact Kafka coordinate by an Iceberg DataFrameWriterV2 overwrite. Evidence is retained in `results/phase2_reject_backfill.json`, `results/phase2_reject_reason_correction.json`, and the historical aggregate `results/phase2_bronze_verification.json`. The one-off helpers are archived under `scripts/archive/phase2_reject_repair/` with a README. The requested clean rerun has not executed, so it has not depended on any repair; its result is blocked before table/topic/checkpoint reset and replay.

### Spark input double-count investigation

Prior progress evidence showed batch 189 reporting `numInputRows: 20912` while its Kafka offsets advanced by 10456. Code inspection found two actions per `foreachBatch` invocation (Bronze append and rejects append) over the Kafka-backed batch lineage without persistence, allowing each action to reevaluate the source. `src/spark/bronze_stream.py` now persists the batch before both writes and unpersists it in `finally`; syntax compilation passed. Runtime progress comparison against Kafka offsets has not been possible, so the fix is not yet verified in a live run.

### Throughput, memory, and remaining verification

The earlier 718/1,243/1,995/2,696/1,876 rows/s sweep and 3,725 rows/s million-row figure are producer-offer/end-to-end observations from the old run, not verified ingest capacity. The earlier latency p50/p95 values (4.648/9.594 seconds) were measured with a 10-second trigger interval. No Phase 2b backlog-drain trial ran; there are no three-trial rates, median, steady-state window, or per-container CPU samples. `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) has an empty `runs` array because the gate prevented trial 1 from starting.

| Clean-rerun invariant check | Result | Evidence |
|---|---|---|
| Bronze row count (100,000) | Blocked | Docker gate; no replay/table query. |
| Distinct Kafka coordinates | Blocked | Docker gate; no replay/table query. |
| No per-partition offset gaps | Blocked | Docker gate; no replay/table query. |
| Distinct event IDs (100,000) | Blocked | Docker gate; no replay/table query. |
| Source sample row-for-row comparison | Blocked | Docker gate; no replay/table query. |
| Reject count (4) | Blocked | Docker gate; no malformed injection/table query. |
| Injected messages present in rejects | Blocked | Docker gate; no malformed injection/table query. |
| Injected messages absent from Bronze | Blocked | Docker gate; no malformed injection/table query. |
| Reject reasons sensible | Blocked | Docker gate; no malformed injection/table query. |

The prior Kafka peak was 1.36 GiB against a 1.5 GiB configured limit. Phase 2b could not inspect Docker `OOMKilled` or restart counts, so the limit decision remains open; no limit was changed. The requested 2.4/2.5 invariant reruns are blocked. The Phase 2b pytest run passed: `============================== 8 passed in 1.58s ==============================` (`results/pytest_summary.json`). Modified Python files passed `py_compile`; this is syntax evidence only, not runtime verification. Phase 3 remains unstarted.

### Restart invariant failure recorded before verifier correction

The first graceful-stop restart attempt published a replay and then `verify_bronze.py` exited with a failed invariant. Exact output: Bronze count 200,000 (expected 200,000), distinct coordinates 200,000 (expected 200,000), but `no_offset_gaps_per_partition` failed with partition 1 `offset_count=66236, min_offset=0, max_offset=66236`; partition 2 `offset_count=66538, min_offset=0, max_offset=66537`; partition 0 `offset_count=67226, min_offset=0, max_offset=67228`. The other checks passed: 100,000 distinct event IDs; 200/200 source sample matches; 4 rejects; 4 injected coordinates found in rejects and 0 in Bronze; no reject-reason mismatches. The verifier's gap calculation considered Bronze alone even though injected messages are intentionally in the separate rejects table. This failure is preserved verbatim in `results/phase2_restart_check.json`; no pipeline tuning was applied before recording it.


### Backlog-drain setup failure recorded before runner correction

Backlog trial 1 stopped before publishing benchmark rows. Exact Docker error: `Error response from daemon: remove de-platform_bronze-checkpoints: volume is in use - [10c51db2dbedaa6d9adfdb5ccce154667e49f33e613e7891a02952da1c52d2d6, 4828bd1593ac559e5c9b5340c31ed980ef01f68ba469ae3b147095580e4ee44e]`. The stream had been stopped but its container still held the checkpoint volume. The failed attempt is preserved in `results/phase2_backlog_drain_attempt1.json`; the benchmark runner will remove the stopped stream container before clearing the checkpoint volume.

The second backlog setup attempt also stopped before publishing rows. After removing the stopped stream container, Docker still rejected checkpoint deletion because the exited `checkpoint-init` container referenced it: `Error response from daemon: remove de-platform_bronze-checkpoints: volume is in use - [10c51db2dbedaa6d9adfdb5ccce154667e49f33e613e7891a02952da1c52d2d6]`. This exact attempt is preserved in `results/phase2_backlog_drain_attempt2.json`; cleanup will remove both stopped service containers before volume deletion.

The third backlog attempt progressed past checkpoint cleanup and published one backlog but failed its count waiter immediately before the streaming job had created Bronze. Exact Spark error from the count waiter: `AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `phase1`.`bronze`.`taxi_trips_raw` cannot be found. Verify the spelling and correctness of the schema and catalog. If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog. To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS.; 'UnresolvedRelation [phase1, bronze, taxi_trips_raw], [], false`. The waiter recorded zero count samples and failed loudly as required. This attempt is preserved in `results/phase2_backlog_drain_attempt3.json`; update the waiter to poll through table creation, while still failing loudly if it collects no count samples.

### Backlog count-waiter refresh issue

The current partial trial has progress records totaling 1,000,000 input rows over 21 batches, with the final trigger carrying 30 rows. The Iceberg REST current-snapshot summary reports `total-records=1000000`, but the count waiter continued polling; its Spark driver had completed at least 147 count jobs without terminating. The partial progress log is preserved as `results/phase2_backlog_drain_partial_run1_progress.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`). The likely cause is a cached Iceberg table relation in the long-lived Spark session; this is an inference from the repeated count jobs and up-to-date Iceberg snapshot summary. The waiter will refresh the table metadata before each count, and the full three-trial measurement will be rerun.

## Phase 2b resumed with Docker running (2026-10-27)

This section supersedes the earlier `blocked` statements below for work rerun on 2026-10-27. Docker gate passed (`docker version`: Docker Desktop 4.85.0, engine 29.6.2, `desktop-linux`). No Phase 3 work was started.

### Clean-room invariant results

| Check | Result | Observed |
|---|---|---|
| Bronze row count | PASS | 100,000 / 100,000 |
| Distinct Kafka coordinates | PASS | 100,000 / 100,000 |
| No per-partition offset gaps | PASS | 33,118 + 33,269 + 33,613 contiguous offsets from zero |
| Distinct event IDs | PASS | 100,000 / 100,000 |
| Source sample row-for-row | PASS | 200 sampled, 0 mismatches (seed 20261023) |
| Reject count | PASS | 4 / 4 |
| Injected messages present in rejects | PASS | 4 / 4 |
| Injected messages absent from Bronze | PASS | 0 in Bronze |
| Reject reasons | PASS | 0 mismatches across invalid JSON, missing required field, wrong type, empty value |

The clean-room replay reset Bronze, rejects, checkpoint, and Kafka topic; replayed 100,000 source rows; injected the malformed set once; and ran `verify_bronze.py`. No table data was manually edited during this run. The archived one-off repair scripts were not used.

### Double-count and restart checks

The changed stream job now persists the Kafka-backed micro-batch across its Bronze and rejects writes and unpersists it afterward. The clean replay compared 20 consecutive batches (IDs 0–19): `numInputRows` exactly equaled the sum of per-partition Kafka offset deltas in all 20; there were zero mismatches. Graceful stop/restart and `docker kill` restart each passed the verifier after recovery. The additional checkpoint Compose down/up marker attempt did not finish: `RuntimeError: timed out waiting for Spark progress to reach Kafka end offsets` (`results/phase2_restart_check.json` top-level remains failed for this additional branch).

### Backlog drain results

Three serialized trials each published exactly 1,000,000 source rows while the stream was stopped, recorded Kafka end offsets, then drained until Bronze count was exactly 1,000,000. Each count waiter collected 38 observations, including initial missing-table polls, and failed loudly if it collected zero count samples. Each trial recorded per-container CPU and memory samples; the complete samples are in `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`).

| Trial | Drain elapsed | Steady-state window | Rows in window | Steady-state rate |
|---:|---:|---:|---:|---:|
| 1 | 308.06 s | 186.56 s (batch 0 end through batch 19 end) | 949,971 | 5,092.09 rows/s |
| 2 | 260.45 s | 191.91 s (batch 0 end through batch 19 end) | 949,971 | 4,950.16 rows/s |
| 3 | 274.22 s | 199.85 s (batch 0 end through batch 19 end) | 949,971 | 4,753.42 rows/s |
| **Median** | **274.22 s** | — | — | **4,950.16 rows/s** |

The window excludes the first/startup batch and the final partial trigger (30 rows). An initial analysis pass used an exact 50,000-offset threshold and reported zero full batches; actual saturated triggers held 49,998–49,999 offsets because the trigger cap is an upper bound across Kafka partitions. The rate analysis was recomputed from the saved raw logs using 49,998–50,000 offsets as the saturated-batch range; no stream settings or source data were changed. `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) retains the analysis revision and raw CPU samples. The earlier 3,725 rows/s figure is a producer-offer/end-to-end measurement, not ingest capacity. Earlier p50/p95 latency was measured with a 10-second trigger interval.

### CPU, Kafka OOM, and restart evidence

Peak CPU by container for trial 1 / 2 / 3, respectively: Kafka 218.91% / 209.72% / 253.42%; Bronze stream 495.91% / 663.28% / 630.17%; Spark count driver 279.92% / 275.91% / 266.73%; producer 99.72% / 108.83% / 105.59%; catalog 24.65% / 44.93% / 32.36%; SeaweedFS 8.50% / 10.98% / 19.50%; readiness 87.95% / 96.66% / 97.14%. Each run's full CPU sample arrays, means, and sample counts are recorded alongside the drain results.

After the runs, `docker inspect` found `OOMKilled=false` and `RestartCount=0` for every container still present (14 containers). Kafka's sampled peak across these trials was 889 MiB / 1.5 GiB; the earlier Phase 2 run had peaked at 1.36 GiB / 1.5 GiB. Kafka did not OOM or restart. Keep the existing 1.5 GiB limit: the earlier observed peak retained roughly 0.14 GiB headroom, with no OOM/restart evidence. Full inspect data: `results/phase2_container_exit_state.json`.

### Component status

| Component / check | Status | Evidence |
|---|---|---|
| Docker Linux engine | PASS | Gate output in clean rerun result |
| Kafka topic and producer | PASS | Three 1,000,000-row offset deltas; no container OOM/restart |
| Bronze and rejects ingestion | PASS | `results/phase2_clean_rerun.json`, all nine checks pass |
| Spark batch accounting | PASS | 20/20 consecutive replay batches match Kafka offset deltas |
| Graceful and kill restart | PASS | Both restart checks pass after catch-up |
| Compose checkpoint down/up marker | FAIL / open | Timed out waiting for Spark progress to reach Kafka end offsets |
| Backlog capacity measurement | PASS | Three trials; median 4,950.16 rows/s steady state |
| Kafka memory limit | PASS for current workload | Keep 1.5 GiB; no OOM/restart; prior max 1.36 GiB |
| Pytest | PASS | `============================== 8 passed in 1.96s ==============================` |

### Open issues

- Diagnose why the extra Compose checkpoint down/up restart marker timed out, even though graceful-stop and kill restart checks passed.
- The current three laptop backlog runs are local Docker Desktop observations; repeat on representative deployment hardware before using them for production sizing.
- Existing historical `results/phase2_bronze_verification.json` and `results/phase2_restart_check.json` retain failed earlier attempts; their later corrected stage evidence is recorded separately and no historical failure was removed.

Results: `results/phase2_clean_rerun.json`, `results/phase2_clean_query_progress.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `results/phase2_double_count_check.json`, `results/phase2_restart_check.json`, `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `results/phase2_backlog_run_1_progress.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `results/phase2_backlog_run_2_progress.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `results/phase2_backlog_run_3_progress.jsonl` (omitted from this export; see `docs/PUBLISHING_NOTES.md`), `results/phase2_backlog_count_run_1.json`, `results/phase2_backlog_count_run_2.json`, `results/phase2_backlog_count_run_3.json`, `results/phase2_container_exit_state.json`, and `results/pytest_summary.json`.
