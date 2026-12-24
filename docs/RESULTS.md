# Results

Measured on one Windows laptop under Docker Desktop (Docker VM about 9.7 GiB, 8 vCPUs); single run unless a trial count is given; not production numbers.

Environment sources: Docker VM capacity from `phase4_backfill_memory_summary.json` (`docker_vm_mem_total_bytes`); CPU count from `phase2_machine_spec.json` (`docker_engine_cpu_cores`).

Each row includes its unit, source JSON and key, and a caveat. Rows whose evidence was excluded for size are marked as omitted.

| Measurement | Value | Unit | Source file and key | Caveat |
|---|---:|---|---|---|
| Full-month Bronze input | 2964624 | events | `phase4_full_month_reload.json` · `expected_rows` | The clean rerun verified the same row count and offset invariants. |
| Full-month publish duration | 606.164 | seconds | `phase4_full_month_reload.json` · `producer.elapsed_seconds` | One producer run; host and Docker scheduling affect elapsed time. |
| Full-month publish rate | 4890.794 | events/s | `phase4_full_month_reload.json` · `producer.achieved_rate_rows_per_second` | One measured run; not a production capacity claim. |
| Full-month drain duration | 636.920748052 | seconds | `phase4_full_month_reload.json` · `drain_elapsed_seconds` | Drain includes the observed stream catch-up interval. |
| Full-month drain rate | 4654.62 | events/s | `phase4_full_month_reload.json` · `expected_rows / drain_elapsed_seconds` | Derived from one full-month drain run. |
| MERGE backlog trial 1 steady-state rate | 5059.092 | rows/s | `phase4_backlog_steady_state_summary.json` · `runs[0].steady_state_rows_per_second` | Derived from the selected saturated-batch window; the raw batch sample is omitted, see PUBLISHING_NOTES. |
| MERGE backlog trial 2 steady-state rate | 5066.998 | rows/s | `phase4_backlog_steady_state_summary.json` · `runs[1].steady_state_rows_per_second` | Derived from the selected saturated-batch window; the raw batch sample is omitted, see PUBLISHING_NOTES. |
| MERGE backlog trial 3 steady-state rate | 4937.094 | rows/s | `phase4_backlog_steady_state_summary.json` · `runs[2].steady_state_rows_per_second` | Derived from the selected saturated-batch window; the raw batch sample is omitted, see PUBLISHING_NOTES. |
| MERGE backlog median steady-state rate | 5059.092 | rows/s | `phase4_backlog_steady_state_summary.json` · `median_steady_state_rows_per_second` | Median of three measured steady-state windows; raw samples are omitted. |
| MERGE 1,000,000-row drain trial 1 | 243.169 | seconds | `phase4_backlog_merge_count_run_1.json` · `elapsed_seconds` | Whole-drain duration for one trial; the compact count result cross-checks the omitted detailed capture. |
| MERGE 1,000,000-row drain trial 2 | 241.252 | seconds | `phase4_backlog_merge_count_run_2.json` · `elapsed_seconds` | Whole-drain duration for one trial; the compact count result cross-checks the omitted detailed capture. |
| MERGE 1,000,000-row drain trial 3 | 251.371 | seconds | `phase4_backlog_merge_count_run_3.json` · `elapsed_seconds` | Whole-drain duration for one trial; the compact count result cross-checks the omitted detailed capture. |
| Earlier append-based median steady-state rate | 4950.163 | rows/s | `phase3_bottleneck_evidence.json` · `median_drain_rows_per_second` | Earlier append-based median; detailed raw capture omitted, and this is historical laptop context. |
| Backfill partitions completed | 32 | partitions | `phase4_full_backfill.json` · `partition_count` | Run state records reverse chronology with outliers in the middle. |
| Backfill wall time | 5930.919 | seconds | `phase4_full_backfill.json` · `backfill_wall_seconds` | Four sequential runner batches; excludes later rerun experiments. |
| Backfill per-partition duration minimum | 105.833 | seconds | `phase4_full_backfill.json` · `partition_duration_seconds.minimum` | Observed range across the 32 recorded partitions. |
| Backfill per-partition duration maximum | 253.476 | seconds | `phase4_full_backfill.json` · `partition_duration_seconds.maximum` | Observed range across the 32 recorded partitions. |
| Six-table parity | 6/6 identical | tables identical | `phase4_full_backfill.json` · `comparison.tables[*].identical` | The comparison checks row counts and business-column checksums. |
| Bronze rows before duplicate replay | 2964624 | rows | `phase4_partition_replay_dupes.json` · `bronze_before.rows` | Baseline before replaying this partition. |
| Bronze rows after duplicate replay | 3041657 | rows | `phase4_partition_replay_dupes.json` · `bronze_after.rows` | Bronze retains duplicate event IDs at new Kafka coordinates. |
| Bronze distinct event IDs before duplicate replay | 2964624 | event IDs | `phase4_partition_replay_dupes.json` · `bronze_before.distinct_event_ids` | Baseline before replaying this partition. |
| Bronze distinct event IDs after duplicate replay | 2964624 | event IDs | `phase4_partition_replay_dupes.json` · `bronze_after.distinct_event_ids` | Distinct IDs remain stable while coordinate rows increase. |
| silver_trips unchanged after duplicate replay | True | boolean | `phase4_partition_replay_dupes.json` · `silver_quarantine_fact.silver_trips.row_count_unchanged + business_hash_unchanged` | Whole-table count and business checksum compared before and after. |
| silver_trips_quarantine unchanged after duplicate replay | True | boolean | `phase4_partition_replay_dupes.json` · `silver_quarantine_fact.silver_trips_quarantine.row_count_unchanged + business_hash_unchanged` | Whole-table count and business checksum compared before and after. |
| fact_trips unchanged after duplicate replay | True | boolean | `phase4_partition_replay_dupes.json` · `silver_quarantine_fact.fact_trips.row_count_unchanged + business_hash_unchanged` | Whole-table count and business checksum compared before and after. |
| Default-path idempotency parity | True | boolean | `phase4_default_path_idempotency.json` · `all_tables_match_baseline` | Whole-table counts and business checksums matched the stored baseline. |
| Bronze layer rows | 2964624 | rows | `phase3_layer_counts.json` · `bronze.row_count` | Snapshot from the Phase 3 layer-count run. |
| Silver layer rows | 2964489 | rows | `phase3_layer_counts.json` · `silver.row_count` | Snapshot from the Phase 3 layer-count run. |
| Quarantine layer rows | 135 | rows | `phase3_layer_counts.json` · `quarantine.row_count` | Snapshot from the Phase 3 layer-count run. |
| Fact layer rows | 2964489 | rows | `phase3_layer_counts.json` · `fact.row_count` | Snapshot from the Phase 3 layer-count run. |
| Quarantine share | 0.004554 | percent | `phase3_layer_counts.json` · `quarantine_share_of_deduplicated_rows × 100` | Share is based on deduplicated staging rows. |
| Hard-rule violations: absurd_trip_distance | 45 | rows | `phase3_layer_counts.json` · `per_rule_violation_counts.absurd_trip_distance` | Counts violations; one quarantined row can violate multiple rules. |
| Hard-rule violations: dropoff_before_pickup | 56 | rows | `phase3_layer_counts.json` · `per_rule_violation_counts.dropoff_before_pickup` | Counts violations; one quarantined row can violate multiple rules. |
| Hard-rule violations: pickup_outside_january_2024 | 18 | rows | `phase3_layer_counts.json` · `per_rule_violation_counts.pickup_outside_january_2024` | Counts violations; one quarantined row can violate multiple rules. |
| Hard-rule violations: trip_duration_over_24h | 16 | rows | `phase3_layer_counts.json` · `per_rule_violation_counts.trip_duration_over_24h` | Counts violations; one quarantined row can violate multiple rules. |
| Compaction before compaction data files | 181 | files | `phase2_compaction.json` · `before.data_file_count` | Single compaction experiment; query median uses three repetitions. |
| Compaction before compaction snapshots | 106 | snapshots | `phase2_compaction.json` · `before.snapshot_count` | Single compaction experiment; query median uses three repetitions. |
| Compaction before compaction aggregate-query median | 2.563345444999868 | seconds | `phase2_compaction.json` · `before.aggregate_query_median_seconds` | Single compaction experiment; query median uses three repetitions. |
| Compaction after compaction data files | 27 | files | `phase2_compaction.json` · `after.data_file_count` | Single compaction experiment; query median uses three repetitions. |
| Compaction after compaction snapshots | 1 | snapshots | `phase2_compaction.json` · `after.snapshot_count` | Single compaction experiment; query median uses three repetitions. |
| Compaction after compaction aggregate-query median | 0.6978203500002564 | seconds | `phase2_compaction.json` · `after.aggregate_query_median_seconds` | Single compaction experiment; query median uses three repetitions. |
| Held-out v1 detection | 29/32 | expected blocks | `phase5_validation_matrix.json` · `summary.v1.true_positives / expected_positive` | Expectation registered before the held-out run; cases use sampled subsets, not full days. |
| Held-out v1 false positives | 1/7 | expected negatives | `phase5_validation_matrix.json` · `summary.v1.false_positive_count / expected_negative` | V1 is the default threshold set; cases are sampled, not full days. |
| Hard-rule held-out cases blocked at 1% | 5 | cases | `phase5_validation_matrix.json` · `cases[].scenario + severity.percent + v1.decision` | The default gate blocked all observed 1% cases in the listed zero-baseline hard-rule categories. |
| V2 threshold disposition | rejected | status | `phase5_validation_matrix.json` · `v2_adopted_as_default + summary.v2.false_positive_count` | Post-hoc v2 blocked every expected negative, including the clean controls; it remains non-default. |
| Controlled dependency outage | 91.3 | seconds | `phase5_stream_resilience.json` · `events[outage_observed_90s].details.seconds` | A controlled catalog outage, not an actual laptop sleep/wake event. |
| Dependency retry attempts during outage | 14 | attempts | `phase5_stream_resilience.json` · `events[outage_observed_90s].details.attempt_count` | Retry count observed during the outage window. |
| Stream RestartCount before outage | 0 | restarts | `phase5_stream_resilience.json` · `events[updated_container_ready_before_outage].details.restart_count` | Recorded immediately before the controlled outage. |
| Stream RestartCount during outage | 0 | restarts | `phase5_stream_resilience.json` · `events[outage_observed_90s].details.restart_count` | Count observed through the outage window. |
| Stream RestartCount after recovery | 0 | restarts | `phase5_stream_resilience.json` · `events[recovered_and_running].details.restart_count` | Recorded after dependencies returned and the stream recovered. |
| Producer environment equivalence | 3/3 | cases identical | `phase4_producer_equivalence_v2.json` · `cases[*].identical` | Byte-for-byte checks cover partition, outliers, and the first 10,000 rows. |
| Equivalent producer event count | 87051 | events across cases | `phase4_producer_equivalence_v2.json` · `sum(cases[*].expected_count)` | The same event is compared across images within each case. |
| Equivalent producer events: case_a_2024_01_15 | 77033 | events | `phase4_producer_equivalence_v2.json` · `cases.case_a_2024_01_15.expected_count` | Count of rows compared byte-for-byte across the two images. |
| Equivalent producer events: case_b_outliers | 18 | events | `phase4_producer_equivalence_v2.json` · `cases.case_b_outliers.expected_count` | Count of rows compared byte-for-byte across the two images. |
| Equivalent producer events: case_c_first_10000 | 10000 | events | `phase4_producer_equivalence_v2.json` · `cases.case_c_first_10000.expected_count` | Count of rows compared byte-for-byte across the two images. |
| 2025 source columns added | cbd_congestion_fee | columns | `phase5_schema_diff_2024_vs_2025.json` · `diff.added[*].column` | January 2025 was compared with January 2024; only the documented file pair was examined. |
| Bronze handling of added field | dropped from contract columns | behavior | `phase5_2025_parser_probe.json` · `base_2025_events.bronze.unknown_cbd_field_present_in_bronze_projection` | Parser output contains only contract columns; schema evolution is not implemented. |
| Peak container memory: de-platform-bronze-stream-1 | 2612.22 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-bronze-stream-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-catalog-1 | 293.5 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-catalog-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-dagster-code-1 | 995.1 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-dagster-code-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-dagster-daemon-1 | 143.3 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-dagster-daemon-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-dagster-webserver-1 | 163.5 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-dagster-webserver-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-kafka-1 | 831.8 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-kafka-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-readiness-1 | 77.93 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-readiness-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-seaweedfs-1 | 1760.26 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-seaweedfs-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |
| Peak container memory: de-platform-spark-thrift-1 | 2331.65 | MiB | `phase4_backfill_memory_summary.json` · `containers.de-platform-spark-thrift-1.peak_mib` | Sampler interval varied; peak resolution is limited by the measured cadence in the source summary. |

## Source omissions

Raw memory samples and large drain artifacts were excluded from this export; this page uses retained summary JSON where available. See [Publishing notes](PUBLISHING_NOTES.md).
