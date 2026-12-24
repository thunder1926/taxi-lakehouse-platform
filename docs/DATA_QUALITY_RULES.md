# Partition data-quality rules

## Scope and derivation

The gate evaluates one `dq_partition_metrics` row per event-date partition. The 31 daily thresholds below use the 31 daily partitions in `results/phase5_dq_metrics_baseline.json`; the separate `outliers` partition uses exact expectations. The thresholds were derived from the same data they are checked against, so zero false positives here is by construction. Injected-data detection was measured separately on 45 preregistered demo cases; v1 and post-hoc v2 results, false positives and false negatives are recorded in `results/phase5_injection_matrix.json`. V2 is only proposed and was selected after seeing v1, so its measured detection is optimistic.

All exact per-partition count thresholds are versioned in `dbt/dq_thresholds.yml` and retain the observed values for each partition. Distribution columns below use min, median, linearly interpolated p95 at `p*(n-1)`, and max.

## Count metrics

Counts use exact equality to the observed per-partition baseline. `bronze_distinct_event_ids` must also match `results/phase4_partition_counts.json`; `silver_rows + quarantine_rows` must equal Bronze distinct IDs. The distribution is shown for every count threshold; the YAML contains the exact expected value by partition.

| Metric | Observed daily distribution | Threshold and rationale |
|---|---|---|
| `classified_rows` | min=67543.0; median=97117.0; p95=110361.5; max=110515.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `bronze_distinct_event_ids` | min=67543.0; median=97117.0; p95=110361.5; max=110515.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `silver_rows` | min=67543.0; median=97114.0; p95=110356.0; max=110513.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `quarantine_rows` | min=0.0; median=4.0; p95=7.5; max=9.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `silver_plus_quarantine_rows` | min=67543.0; median=97117.0; p95=110361.5; max=110515.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_null_pickup_datetime` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_null_dropoff_datetime` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_dropoff_before_pickup` | min=0.0; median=2.0; p95=5.0; max=6.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_trip_duration_over_24h` | min=0.0; median=0.0; p95=1.5; max=2.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_pickup_outside_january_2024` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_negative_trip_distance` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_absurd_trip_distance` | min=0.0; median=1.0; p95=3.5; max=4.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_null_or_missing_pickup_location` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `violation_count_null_or_missing_dropoff_location` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `flag_count_zero_trip_distance` | min=1343.0; median=1807.0; p95=2765.0; max=4304.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `flag_count_null_or_zero_passenger_count` | min=2757.0; median=5287.0; p95=9329.5; max=11249.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `flag_count_negative_fare_amount` | min=930.0; median=1211.0; p95=1397.5; max=1470.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `flag_count_negative_total_amount` | min=888.0; median=1164.0; p95=1296.0; max=1383.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `flag_count_negative_tip_amount` | min=0.0; median=3.0; p95=7.0; max=11.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `flag_count_negative_tolls_amount` | min=38.0; median=66.0; p95=85.0; max=95.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `null_count_pickup_datetime` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `null_count_dropoff_datetime` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `null_count_pickup_location_id` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `null_count_dropoff_location_id` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |
| `null_count_payment_type` | min=0.0; median=0.0; p95=0.0; max=0.0 | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |

## Exact count thresholds by partition
Daily observed values below follow `2024-01-01` through `2024-01-31` in order; each value is also the exact threshold for that partition. The separate outliers value is listed in the last column.

| Metric | Observed daily counts / exact thresholds (Jan 1 through Jan 31) | Outliers observed / threshold | Rule |
|---|---|---:|---|
| `classified_rows` | `81013, 75519, 82427, 102901, 103178, 97117, 67543, 80034, 93962, 95000, 105010, 103655, 104758, 94420, 77033, 93057, 110365, 110358, 95951, 108768, 84502, 85650, 99891, 105120, 110318, 105804, 110515, 92837, 84547, 101233, 102120` | 18 | exact equality to observed per-partition count |
| `bronze_distinct_event_ids` | `81013, 75519, 82427, 102901, 103178, 97117, 67543, 80034, 93962, 95000, 105010, 103655, 104758, 94420, 77033, 93057, 110365, 110358, 95951, 108768, 84502, 85650, 99891, 105120, 110318, 105804, 110515, 92837, 84547, 101233, 102120` | 18 | exact equality to observed per-partition count |
| `silver_rows` | `81010, 75512, 82422, 102899, 103173, 97114, 67543, 80028, 93956, 94994, 105006, 103649, 104754, 94416, 77032, 93048, 110357, 110355, 95949, 108764, 84497, 85646, 99890, 105116, 110316, 105799, 110513, 92836, 84547, 101231, 102117` | 0 | exact equality to observed per-partition count |
| `quarantine_rows` | `3, 7, 5, 2, 5, 3, 0, 6, 6, 6, 4, 6, 4, 4, 1, 9, 8, 3, 2, 4, 5, 4, 1, 4, 2, 5, 2, 1, 0, 2, 3` | 18 | exact equality to observed per-partition count |
| `silver_plus_quarantine_rows` | `81013, 75519, 82427, 102901, 103178, 97117, 67543, 80034, 93962, 95000, 105010, 103655, 104758, 94420, 77033, 93057, 110365, 110358, 95951, 108768, 84502, 85650, 99891, 105120, 110318, 105804, 110515, 92837, 84547, 101233, 102120` | 18 | exact equality to observed per-partition count |
| `violation_count_null_pickup_datetime` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `violation_count_null_dropoff_datetime` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `violation_count_dropoff_before_pickup` | `2, 3, 3, 2, 4, 1, 0, 6, 3, 3, 2, 2, 0, 1, 1, 6, 4, 3, 2, 2, 3, 1, 0, 0, 0, 1, 1, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `violation_count_trip_duration_over_24h` | `0, 1, 1, 0, 0, 1, 0, 0, 1, 2, 0, 1, 0, 1, 0, 0, 1, 0, 0, 1, 0, 1, 0, 2, 1, 0, 0, 0, 0, 1, 1` | 0 | exact equality to observed per-partition count |
| `violation_count_pickup_outside_january_2024` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 18 | exact equality to observed per-partition count |
| `violation_count_negative_trip_distance` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `violation_count_absurd_trip_distance` | `1, 3, 1, 0, 1, 1, 0, 0, 2, 1, 2, 3, 4, 2, 0, 3, 3, 0, 0, 1, 2, 2, 1, 2, 1, 4, 1, 1, 0, 1, 2` | 0 | exact equality to observed per-partition count |
| `violation_count_null_or_missing_pickup_location` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `violation_count_null_or_missing_dropoff_location` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `flag_count_zero_trip_distance` | `4304, 1541, 1431, 1541, 1802, 2134, 1422, 1343, 2562, 1525, 1807, 1990, 1897, 2174, 1413, 1867, 2697, 2207, 1773, 2833, 2138, 1581, 1774, 1581, 2132, 1847, 1926, 2419, 1469, 1626, 1615` | 0 | exact equality to observed per-partition count |
| `flag_count_null_or_zero_passenger_count` | `11249, 2851, 2757, 3724, 4238, 6122, 3244, 2977, 8305, 4007, 4478, 5522, 5792, 6490, 3739, 6444, 9085, 7047, 5060, 9574, 6217, 3963, 5287, 4744, 6362, 5680, 5795, 8456, 3497, 4326, 4595` | 0 | exact equality to observed per-partition count |
| `flag_count_negative_fare_amount` | `1306, 1097, 1130, 1286, 1325, 1302, 982, 1053, 1143, 1028, 1211, 1233, 1344, 1271, 930, 1046, 1291, 1251, 1214, 1412, 1177, 1117, 1202, 1209, 1288, 1383, 1470, 1364, 1051, 1146, 1185` | 1 | exact equality to observed per-partition count |
| `flag_count_negative_total_amount` | `1205, 1086, 1124, 1281, 1300, 1224, 958, 1043, 995, 1009, 1182, 1190, 1292, 1201, 888, 975, 1168, 1184, 1164, 1280, 1107, 1084, 1108, 1149, 1185, 1277, 1383, 1172, 1026, 1117, 1146` | 1 | exact equality to observed per-partition count |
| `flag_count_negative_tip_amount` | `3, 11, 3, 1, 6, 3, 3, 2, 4, 4, 6, 1, 1, 3, 2, 4, 1, 3, 0, 2, 2, 8, 3, 4, 2, 5, 2, 0, 5, 3, 5` | 0 | exact equality to observed per-partition count |
| `flag_count_negative_tolls_amount` | `95, 75, 87, 82, 73, 66, 68, 55, 48, 61, 83, 70, 66, 76, 72, 65, 75, 61, 61, 46, 53, 76, 54, 54, 73, 69, 52, 68, 55, 58, 38` | 0 | exact equality to observed per-partition count |
| `null_count_pickup_datetime` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `null_count_dropoff_datetime` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `null_count_pickup_location_id` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `null_count_dropoff_location_id` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |
| `null_count_payment_type` | `0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0` | 0 | exact equality to observed per-partition count |

## Rate thresholds

Each rate uses `max(3 * observed daily maximum, 0.001)`. The absolute floor is 0.1 percentage point when rendered as a percentage.

| Metric | Observed daily maximum | Threshold | Rationale |
|---|---:|---:|---|
| `quarantine_rate` | 9.671491666398014e-05 (0.0096714917%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |
| `flag_rate_zero_trip_distance` | 0.05312727586930493 (5.3127276%) | 0.15938182760791478 (15.938183%) | `max(3 * observed max, 0.001)` |
| `flag_rate_null_or_zero_passenger_count` | 0.13885425795859924 (13.885426%) | 0.4165627738757977 (41.656277%) | `max(3 * observed max, 0.001)` |
| `flag_rate_negative_fare_amount` | 0.01612086949008184 (1.6120869%) | 0.04836260847024552 (4.8362608%) | `max(3 * observed max, 0.001)` |
| `flag_rate_negative_total_amount` | 0.014874155999654377 (1.4874156%) | 0.04462246799896313 (4.4622468%) | `max(3 * observed max, 0.001)` |
| `flag_rate_negative_tip_amount` | 0.00014565870840450748 (0.014565871%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |
| `flag_rate_negative_tolls_amount` | 0.001172651302877316 (0.11726513%) | 0.0035179539086319478 (0.35179539%) | `max(3 * observed max, 0.001)` |
| `null_rate_pickup_datetime` | 0.0 (0%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |
| `null_rate_dropoff_datetime` | 0.0 (0%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |
| `null_rate_pickup_location_id` | 0.0 (0%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |
| `null_rate_dropoff_location_id` | 0.0 (0%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |
| `null_rate_payment_type` | 0.0 (0%) | 0.001 (0.1%) | `max(3 * observed max, 0.001)` |

## Drift thresholds

For each mean, compute `abs(value - daily_median) / max(abs(daily_median), 1e-12)`. The allowed relative deviation is four times the largest such deviation observed across the 31 daily partitions.

| Metric | Observed median | Largest observed relative deviation | Allowed relative deviation | Rationale |
|---|---:|---:|---:|---|
| `mean_fare_amount` | 18.061972402947067 | 0.2062669193247232 | 0.8250676772988929 | `4 * observed maximum relative deviation` |
| `mean_trip_distance` | 3.192038865612572 | 0.2814251503705651 | 1.1257006014822604 | `4 * observed maximum relative deviation` |
| `mean_tip_pct` | 0.2105251092188671 | 2.4494874623510823 | 9.79794984940433 | `4 * observed maximum relative deviation` |
| `mean_duration_minutes` | 15.6982669988 | 0.11640186217623139 | 0.46560744870492554 | `4 * observed maximum relative deviation` |

## Outliers expectations

| Metric | Observed / expected | Rule |
|---|---:|---|
| `bronze_distinct_event_ids` | 18 | Exact Phase 4 source partition count |
| `silver_rows` | 0 | No outlier event is accepted into Silver |
| `quarantine_rows` | 18 | Every outlier event is quarantined |

Outliers do not use daily rate or drift thresholds because their intentional 100% quarantine rate and empty-Silver means are not comparable to ordinary January days.

## Blocking behavior

`dq_gate` is a blocking asset check on `staging/dq_partition_metrics`. A failed check records `quality_gate=blocked` and structured breach reasons (metric, observed value, threshold, and rule); Dagster must not materialize `gold/fact_trips` for that partition. An explicit override run requires a non-empty `override_reason`, records the override and reason, and allows Gold to proceed.

Marts remain a separate job. A blocked partition is absent from marts because its fact partition was not updated.

Threshold file: `dbt/dq_thresholds.yml`. Baseline evidence: `results/phase5_dq_metrics_baseline.json`.
