{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='partition_key',
    file_format='iceberg',
    partition_by=['partition_key']
) }}


with bronze_partitioned as (
    select
        event_id,
        {{ dq_partition_key('event_time') }} as partition_key
    from {{ source('bronze', 'taxi_trips_raw') }}
    where event_id is not null
      {{ dq_partition_window_predicate('event_time') }}
), bronze_counts as (
    select partition_key, count(distinct event_id) as bronze_distinct_event_ids
    from bronze_partitioned
    group by partition_key
), staged_partitioned as (
    select
        event_id,
        {{ dq_partition_key('event_time') }} as partition_key,
        pickup_datetime,
        dropoff_datetime,
        pickup_location_id,
        dropoff_location_id,
        payment_type,
        fare_amount,
        total_amount,
        tip_amount,
        tolls_amount,
        trip_distance,
        passenger_count,
        rule_violations,
        quality_flags
    from {{ ref('stg_trips') }}
    where event_id is not null
      {{ dq_partition_window_predicate('event_time') }}
), stage_counts as (
    select
        partition_key,
        count(distinct event_id) as classified_rows,
        sum(case when array_contains(rule_violations, 'null_pickup_datetime') then 1 else 0 end) as violation_count_null_pickup_datetime,
        sum(case when array_contains(rule_violations, 'null_dropoff_datetime') then 1 else 0 end) as violation_count_null_dropoff_datetime,
        sum(case when array_contains(rule_violations, 'dropoff_before_pickup') then 1 else 0 end) as violation_count_dropoff_before_pickup,
        sum(case when array_contains(rule_violations, 'trip_duration_over_24h') then 1 else 0 end) as violation_count_trip_duration_over_24h,
        sum(case when array_contains(rule_violations, 'pickup_outside_january_2024') then 1 else 0 end) as violation_count_pickup_outside_january_2024,
        sum(case when array_contains(rule_violations, 'negative_trip_distance') then 1 else 0 end) as violation_count_negative_trip_distance,
        sum(case when array_contains(rule_violations, 'absurd_trip_distance') then 1 else 0 end) as violation_count_absurd_trip_distance,
        sum(case when array_contains(rule_violations, 'null_or_missing_pickup_location') then 1 else 0 end) as violation_count_null_or_missing_pickup_location,
        sum(case when array_contains(rule_violations, 'null_or_missing_dropoff_location') then 1 else 0 end) as violation_count_null_or_missing_dropoff_location,
        sum(case when array_contains(quality_flags, 'zero_trip_distance') then 1 else 0 end) as flag_count_zero_trip_distance,
        sum(case when array_contains(quality_flags, 'null_or_zero_passenger_count') then 1 else 0 end) as flag_count_null_or_zero_passenger_count,
        sum(case when array_contains(quality_flags, 'negative_fare_amount') then 1 else 0 end) as flag_count_negative_fare_amount,
        sum(case when array_contains(quality_flags, 'negative_total_amount') then 1 else 0 end) as flag_count_negative_total_amount,
        sum(case when array_contains(quality_flags, 'negative_tip_amount') then 1 else 0 end) as flag_count_negative_tip_amount,
        sum(case when array_contains(quality_flags, 'negative_tolls_amount') then 1 else 0 end) as flag_count_negative_tolls_amount,
        sum(case when pickup_datetime is null then 1 else 0 end) as null_count_pickup_datetime,
        sum(case when dropoff_datetime is null then 1 else 0 end) as null_count_dropoff_datetime,
        sum(case when pickup_location_id is null then 1 else 0 end) as null_count_pickup_location_id,
        sum(case when dropoff_location_id is null then 1 else 0 end) as null_count_dropoff_location_id,
        sum(case when payment_type is null then 1 else 0 end) as null_count_payment_type
    from staged_partitioned
    group by partition_key
), silver_partitioned as (
    select
        event_id,
        {{ dq_partition_key('event_time') }} as partition_key,
        fare_amount,
        trip_distance,
        tip_amount,
        pickup_datetime,
        dropoff_datetime
    from {{ ref('silver_trips') }}
    where event_id is not null
      {{ dq_partition_window_predicate('event_time') }}
), silver_counts as (
    select
        partition_key,
        count(distinct event_id) as silver_rows,
        avg(fare_amount) as mean_fare_amount,
        avg(trip_distance) as mean_trip_distance,
        avg(case when fare_amount > 0 and tip_amount is not null then tip_amount / fare_amount end) as mean_tip_pct,
        avg(case when pickup_datetime is not null and dropoff_datetime is not null
            then (unix_timestamp(dropoff_datetime) - unix_timestamp(pickup_datetime)) / 60.0 end) as mean_duration_minutes
    from silver_partitioned
    group by partition_key
), quarantine_partitioned as (
    select
        event_id,
        {{ dq_partition_key('event_time') }} as partition_key
    from {{ ref('silver_trips_quarantine') }}
    where event_id is not null
      {{ dq_partition_window_predicate('event_time') }}
), quarantine_counts as (
    select partition_key, count(distinct event_id) as quarantine_rows
    from quarantine_partitioned
    group by partition_key
), combined as (
    select
        bronze.partition_key,
        bronze.bronze_distinct_event_ids,
        coalesce(stage.classified_rows, 0) as classified_rows,
        coalesce(silver.silver_rows, 0) as silver_rows,
        coalesce(quarantine.quarantine_rows, 0) as quarantine_rows,
        coalesce(silver.silver_rows, 0) + coalesce(quarantine.quarantine_rows, 0) as silver_plus_quarantine_rows,
        coalesce(stage.violation_count_null_pickup_datetime, 0) as violation_count_null_pickup_datetime,
        coalesce(stage.violation_count_null_dropoff_datetime, 0) as violation_count_null_dropoff_datetime,
        coalesce(stage.violation_count_dropoff_before_pickup, 0) as violation_count_dropoff_before_pickup,
        coalesce(stage.violation_count_trip_duration_over_24h, 0) as violation_count_trip_duration_over_24h,
        coalesce(stage.violation_count_pickup_outside_january_2024, 0) as violation_count_pickup_outside_january_2024,
        coalesce(stage.violation_count_negative_trip_distance, 0) as violation_count_negative_trip_distance,
        coalesce(stage.violation_count_absurd_trip_distance, 0) as violation_count_absurd_trip_distance,
        coalesce(stage.violation_count_null_or_missing_pickup_location, 0) as violation_count_null_or_missing_pickup_location,
        coalesce(stage.violation_count_null_or_missing_dropoff_location, 0) as violation_count_null_or_missing_dropoff_location,
        coalesce(stage.flag_count_zero_trip_distance, 0) as flag_count_zero_trip_distance,
        coalesce(stage.flag_count_null_or_zero_passenger_count, 0) as flag_count_null_or_zero_passenger_count,
        coalesce(stage.flag_count_negative_fare_amount, 0) as flag_count_negative_fare_amount,
        coalesce(stage.flag_count_negative_total_amount, 0) as flag_count_negative_total_amount,
        coalesce(stage.flag_count_negative_tip_amount, 0) as flag_count_negative_tip_amount,
        coalesce(stage.flag_count_negative_tolls_amount, 0) as flag_count_negative_tolls_amount,
        coalesce(stage.null_count_pickup_datetime, 0) as null_count_pickup_datetime,
        coalesce(stage.null_count_dropoff_datetime, 0) as null_count_dropoff_datetime,
        coalesce(stage.null_count_pickup_location_id, 0) as null_count_pickup_location_id,
        coalesce(stage.null_count_dropoff_location_id, 0) as null_count_dropoff_location_id,
        coalesce(stage.null_count_payment_type, 0) as null_count_payment_type,
        silver.mean_fare_amount,
        silver.mean_trip_distance,
        silver.mean_tip_pct,
        silver.mean_duration_minutes
    from bronze_counts bronze
    left join stage_counts stage using (partition_key)
    left join silver_counts silver using (partition_key)
    left join quarantine_counts quarantine using (partition_key)
)
select
    *,
    case when bronze_distinct_event_ids > 0 then cast(quarantine_rows as double) / bronze_distinct_event_ids else 0.0 end as quarantine_rate,
    case when classified_rows > 0 then cast(flag_count_zero_trip_distance as double) / classified_rows else 0.0 end as flag_rate_zero_trip_distance,
    case when classified_rows > 0 then cast(flag_count_null_or_zero_passenger_count as double) / classified_rows else 0.0 end as flag_rate_null_or_zero_passenger_count,
    case when classified_rows > 0 then cast(flag_count_negative_fare_amount as double) / classified_rows else 0.0 end as flag_rate_negative_fare_amount,
    case when classified_rows > 0 then cast(flag_count_negative_total_amount as double) / classified_rows else 0.0 end as flag_rate_negative_total_amount,
    case when classified_rows > 0 then cast(flag_count_negative_tip_amount as double) / classified_rows else 0.0 end as flag_rate_negative_tip_amount,
    case when classified_rows > 0 then cast(flag_count_negative_tolls_amount as double) / classified_rows else 0.0 end as flag_rate_negative_tolls_amount,
    case when classified_rows > 0 then cast(null_count_pickup_datetime as double) / classified_rows else 0.0 end as null_rate_pickup_datetime,
    case when classified_rows > 0 then cast(null_count_dropoff_datetime as double) / classified_rows else 0.0 end as null_rate_dropoff_datetime,
    case when classified_rows > 0 then cast(null_count_pickup_location_id as double) / classified_rows else 0.0 end as null_rate_pickup_location_id,
    case when classified_rows > 0 then cast(null_count_dropoff_location_id as double) / classified_rows else 0.0 end as null_rate_dropoff_location_id,
    case when classified_rows > 0 then cast(null_count_payment_type as double) / classified_rows else 0.0 end as null_rate_payment_type
from combined
