# Phase 3 report

## Outcome and scope

Phase 3 is complete. Phase 4 was not started. The initial required Docker gate had a Server section. The dbt full-month build, quality tests, idempotency check, duplicate replay check, layer counts, docs generation, clean-room stream invariants, graceful stop, Docker kill recovery, checkpoint marker checks, and final pytest were verified. The final clean-room stream tests reset Bronze after the full-month dbt measurements; therefore the full-month layer counts and dbt tables below are a pre-reset snapshot, while current Bronze has 500,001 valid rows (the original 100,000-row clean-room load, four 100,000-row replays, and one checkpoint marker) plus four malformed records in rejects.

## A. Explanations and rule decisions

### A1. `src/spark/bronze_stream.py` coordinate MERGE change

The workspace has no Git `HEAD`, so a repository-generated before/after diff is unavailable. The Phase 3 change was recorded as approximately +21/-3; the functional change is shown here from the current source:

```diff
+def _merge_by_kafka_coordinates(rows, table, batch_id, kind):
+    temp_name = f"_{kind}_batch_{batch_id}"
+    rows.createOrReplaceTempView(temp_name)
+    columns = rows.columns
+    insert_columns = ", ".join(f"`{column}`" for column in columns)
+    insert_values = ", ".join(f"source.`{column}`" for column in columns)
+    spark = rows.sparkSession
+    spark.sql(f"""
+        MERGE INTO {table} AS target
+        USING {temp_name} AS source
+          ON target.kafka_topic = source.kafka_topic
+         AND target.kafka_partition = source.kafka_partition
+         AND target.kafka_offset = source.kafka_offset
+        WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})
+    """)
+    spark.catalog.dropTempView(temp_name)
-
-    bronze_rows.writeTo(BRONZE).append()
+    _merge_by_kafka_coordinates(bronze_rows, BRONZE, batch_id, "bronze")
-
-    rejects.writeTo(REJECTS).append()
+    _merge_by_kafka_coordinates(rejects, REJECTS, batch_id, "rejects")
```

The insert-only MERGE fixes duplicate Bronze/reject rows when Iceberg commits a `foreachBatch` write but Spark is interrupted before committing its checkpoint offsets. On replay the same Kafka coordinate is already present and is not inserted again. It does not collapse distinct Kafka coordinates that carry the same `event_id`; staging performs that separate deduplication.

`scripts/phase3_analyze_duplicate_coordinates.py` found that the interrupted/resumed append run contained 49,999 extra rows in 49,999 duplicate `(kafka_partition, kafka_offset)` groups. Partition 0 had 16,679 extras at offsets 583753–600431; partition 1 had 16,661 at 583111–599771; partition 2 had 16,659 at 583086–599744. The interval began at the interrupted batch replay boundary. The failed full-month verifier observed 3,014,623 rows instead of 2,964,624, with only 2,964,624 distinct coordinates. This was the append/checkpoint commit gap, not a producer duplicate. Evidence: `results/phase3_duplicate_coordinates.json`, the failed and clean entries in `results/phase3_bronze_full_month_verify.json`, and the passing merge probe `results/phase3_coordinate_merge_probe.json`. The clean full-month load passed with 2,964,624 unique-coordinate rows.

### A2. dbt image patch

`infra/dbt_patches/sitecustomize.py` replaces `pyhive.hive.Cursor._fetch_more`. It marks a successful operation with `hasResultSet=false`, or a fetch response with `results.columns is None`, as a finished empty result; ordinary columnar SELECT fetches retain PyHive's normal behavior. It works around PyHive 0.7.0 raising `TypeError: 'NoneType' object is not iterable` when dbt-spark's unit-test macro fetches metadata for a successful Spark Thrift `CREATE OR REPLACE TEMPORARY VIEW ... WHERE false LIMIT 0` operation. Removing the patch and retrying with healthy Thrift reproduced `Compilation Error: 'NoneType' object is not iterable` (`results/phase3_pyhive_no_shim_retry.json` and `.log`, `PASS=0 WARN=0 ERROR=1 SKIP=0 NO-OP=0 REUSED=0 TOTAL=1`). The patch remains necessary for this path and is documented in `docs/DECISIONS.md`.

### A3. Quality rule handling

Every rule is classified in `docs/DATA_QUALITY_RULES.md` and applied through `trip_quality_rules` and `stg_trips`. Hard temporal, impossible-input, out-of-period, negative-distance, absurd-distance, and missing-zone rules populate `rule_violations` and quarantine the row. Zero distance, null/zero passengers, and negative fare, total, tip, or tolls populate `quality_flags` only and remain in Silver because service exceptions, unknown counts, refunds, and accounting reversals can be legitimate. Unit-test fixtures contain per-row expected arrays and only the tested output columns.

## B. dbt layers and replay

The final no-input build succeeded twice, with the streaming job stopped for the builds. Each successful build reported 12 models, 31 tests (30 generic/singular and one unit), and three seeds: 46 successful nodes total, zero failed and zero skipped. See `results/phase3_dbt_final_build1.json`, `results/phase3_dbt_final_build2.json`, and `results/phase3_dbt_duplicate_replay_build.json`.

The full-month counts and per-rule query counts are recorded in `results/phase3_layer_counts.json`:

| Layer / rule | Rows |
|---|---:|
| Bronze | 2,964,624 |
| Deduplicated staging | 2,964,624 |
| Silver | 2,964,489 |
| Quarantine | 135 |
| Fact | 2,964,489 |
| Quarantine share of deduplicated rows | 0.0045537% |
| `absurd_trip_distance` | 45 |
| `dropoff_before_pickup` | 56 |
| `pickup_outside_january_2024` | 18 |
| `trip_duration_over_24h` | 16 |
| `negative_fare_amount` (flag only) | 37,448 |
| `negative_tip_amount` (flag only) | 102 |
| `negative_tolls_amount` (flag only) | 2,035 |
| `negative_total_amount` (flag only) | 35,504 |
| `null_or_zero_passenger_count` (flag only) | 171,627 |
| `zero_trip_distance` (flag only) | 60,371 |

Bronze event IDs reconciled exactly to Silver plus quarantine (2,964,624); no layer had zero rows. The model tables were visible in the count script's Iceberg catalog after the successful build.

The no-input second build produced identical row counts and both key/full-row checksums for every model table:

| Model table | Rows before = after | Checksums |
|---|---:|---|
| `trip_quality_rules` | 2,964,624 | identical |
| `stg_trips` | 2,964,624 | identical |
| `silver_trips` | 2,964,489 | identical |
| `silver_trips_quarantine` | 135 | identical |
| `dim_date` | 7,703 | identical |
| `dim_payment_type` | 7 | identical |
| `dim_rate_code` | 7 | identical |
| `dim_zone` | 265 | identical |
| `fact_trips` | 2,964,489 | identical |
| `mart_daily_revenue_by_borough` | 245 | identical |
| `mart_hourly_demand_by_zone` | 77,517 | identical |
| `mart_top_pickup_zones_daily` | 310 | identical |

The duplicate replay sent the same 100,000 events (source rows `[0,100000)`) again. Bronze increased from 2,964,624 to 3,064,624, while distinct event IDs remained 2,964,624. After dbt build, `silver_trips` (2,964,489), `silver_trips_quarantine` (135), and `fact_trips` (2,964,489) each retained identical row counts and key/full-row checksums. Full evidence: `results/phase3_duplicate_replay.json` and its before/after fingerprint files.

## C. Final-code streaming checks

Checkpoint markers are checked without a shared progress file: the helper waits until the checkpoint's committed offsets reach Kafka end offsets, then queries Bronze by partition and offset. The two passing records are `results/phase3_checkpoint_marker_restart_1.json` and `_2.json`; their coordinate checks are separate JSON files. Run 1 recorded a 4.319-second warm-up and 80.988-second Compose restart driver startup; its marker reached the checkpoint in 55.315 seconds. Run 2 recorded 8.191 seconds for a direct stream restart and 34.796 seconds marker-to-checkpoint. Both coordinate queries returned exactly one Bronze row. Several Compose wrappers emitted native output errors after the underlying offset/coordinate assertions; those attempt artifacts and exact errors are preserved. The final checks rely on the committed-offset samples and independent passing coordinate results, not the shared progress file.

The clean-room invariant run passed 100,000 real TLC events plus four labelled malformed messages: Bronze count 100,000, 100,000 distinct event IDs and Kafka coordinates, no coordinate gaps, 200/200 source sample matches, four rejects with expected reasons, all four malformed coordinates in rejects and none in Bronze. See `results/phase3_cleanroom_invariants.json`, `results/phase3_cleanroom_bronze_verification.json`, and `results/phase3_malformed_injection.json`.

| Clean-room invariant | Observed | Expected | Status |
|---|---:|---:|---|
| Bronze rows | 100,000 | 100,000 | pass |
| Distinct Kafka coordinates | 100,000 | all Bronze rows unique | pass |
| Coordinate continuity | 100,004 Bronze + reject coordinates; zero gaps | 100,004 distinct coordinates | pass |
| Distinct event IDs | 100,000 | 100,000 | pass |
| Real-source sample comparison | 200 samples; 0 mismatches | 0 mismatches | pass |
| Reject rows | 4 | 4 | pass |
| Injected malformed inputs present in rejects | 4 of 4 | 4 of 4 | pass |
| Injected malformed coordinates present in Bronze | 0 | 0 | pass |
| Reject reasons | 0 mismatches | 0 mismatches | pass |

The final restart suite passed graceful stop, Docker kill recovery, and Compose down/up with named checkpoint retention (`results/phase3_restart_check.json`). Graceful and kill each replayed 100,000 events and reached checkpoint offsets before invariant verification; Bronze totals were 400,000 and 500,000 respectively. The final checkpoint marker produced 500,001 Bronze rows. All three corresponding invariant results passed, including four rejects and no Kafka coordinate gaps. An earlier retry failed because its baseline was stale: exact `bronze_row_count` observed 200,000, expected 300,000; its other eight checks passed. The prior interrupted attempt had already created a 200,000-row base. A stale Phase 2 progress file also allowed an early “caught up” result after topic offsets reset. This failure is preserved in `results/phase3_restart_check_attempt1_failed.json` and `results/phase3_restart_check_attempt1_verification.json`; the helper was corrected to wait on committed checkpoint offsets before the passing rerun.

## D. Drain CPU and memory

CPU analysis was recomputed from `results/phase2_backlog_drain.json` (omitted from this export; see `docs/PUBLISHING_NOTES.md`) using only each run's drain window. Drain rates were 5,092.095, 4,950.163, and 4,753.420 rows/s (median 4,950.163). Producer container samples during those windows: zero. The stream was the largest sustained CPU consumer (means 59.360%, 109.919%, 133.818%; peaks 495.91%, 663.28%, 630.17%). Kafka means were 4.507%, 5.598%, 5.900%; SeaweedFS means were 1.320%, 1.960%, 2.585%. No sampled container has a configured CPU quota in `compose.yaml`; the evidence does not establish which resource limited the roughly 4,950 rows/s drain. The full per-container/window result is `results/phase3_bottleneck_evidence.json`.

Peak memory across final dbt builds was 2.736 GiB / 3 GiB in `de-platform-spark-thrift-1`, sampled 695 times in the second no-input build; there were no sampling errors. See `results/phase3_dbt_final_build2.json`.

`dbt docs generate` completed with exit code 0 and wrote `dbt/target/catalog.json`; result: `results/phase3_docs_generate.json`.

## Component status

| Component | Status | Pinned version / evidence |
|---|---|---|
| Docker Desktop | verified | 4.85.0; required Server section present |
| Kafka | verified | 4.1.0; three-partition replay topic |
| Spark Structured Streaming | verified | Spark 3.5.6 / Iceberg 1.9.2; coordinate MERGE and checkpoint recovery |
| Bronze / rejects | verified | Insert-only MERGE by Kafka coordinate; clean-room and restart checks pass |
| dbt runtime | verified | dbt-core 1.12.6, dbt-spark 1.9.2, PyHive 0.7.0 with recorded compatibility patch |
| Silver / quarantine / fact / marts | verified | 12 Iceberg table/incremental models; repeated-build and duplicate-replay checks pass |
| Pytest | passed | `============================== 8 passed in 0.70s ==============================`; `results/pytest_summary.json`. |
| Phase 4 Dagster | not started | Out of scope |

## Open issues and limits

- C's clean-room/restart checks intentionally reset Bronze after the full-month dbt and replay results. Current Bronze after the final restart suite is a 500,000-row repeated replay plus the checkpoint marker, with four malformed records in rejects; the 2,964,624-row full-month Silver/gold tables are retained from the pre-reset B measurements. Rebuild dbt from a complete Bronze load before using these layers together.
- The checkpoint marker PowerShell wrapper emitted `Container de-platform-catalog-1 Running` after reaching the checkpoint and after an independent coordinate query had passed. The passing result files expose the measurements separately; make the wrapper's Docker output handling quieter before relying on it for future automated runs.
- The CPU samples identify the stream as the largest observed CPU consumer, but they do not support a definitive resource bottleneck claim.

No Phase 4 work was started; no Git commit or push was made; `spikes/` was not changed.

