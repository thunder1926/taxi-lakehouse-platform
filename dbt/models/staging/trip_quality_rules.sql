{{ config(materialized='table', file_format='iceberg') }}

with ranked as (
    select *, row_number() over (
        partition by event_id order by kafka_partition asc, kafka_offset asc
    ) as _event_rank
    from {{ source('bronze', 'taxi_trips_raw') }}
    {% if not var('demo_mode', false) and var('window_start', none) and var('window_end', none) %}
      {% if var('window_start') == 'outliers' %}
        where (to_date(tpep_pickup_datetime) < date '2024-01-01' or to_date(tpep_pickup_datetime) > date '2024-01-31' or tpep_pickup_datetime is null)
      {% else %}
        where to_date(tpep_pickup_datetime) >= date '{{ var("window_start") }}'
          and to_date(tpep_pickup_datetime) <= date '{{ var("window_end") }}'
      {% endif %}
    {% endif %}
), base as (
    select
        event_id,
        to_timestamp(tpep_pickup_datetime) as pickup_datetime,
        to_timestamp(tpep_dropoff_datetime) as dropoff_datetime,
        cast(passenger_count as bigint) as passenger_count,
        cast(trip_distance as double) as trip_distance,
        cast(PULocationID as int) as pickup_location_id,
        cast(DOLocationID as int) as dropoff_location_id,
        cast(fare_amount as double) as fare_amount,
        cast(total_amount as double) as total_amount,
        cast(tip_amount as double) as tip_amount,
        cast(tolls_amount as double) as tolls_amount
    from ranked where _event_rank = 1
), located as (
    select trips.*,
        pu.LocationID as matched_pickup_location_id,
        do.LocationID as matched_dropoff_location_id
    from base trips
    left join {{ ref('taxi_zone_lookup') }} pu
      on trips.pickup_location_id = cast(pu.LocationID as int)
    left join {{ ref('taxi_zone_lookup') }} do
      on trips.dropoff_location_id = cast(do.LocationID as int)
)
select
    event_id,
    filter(array(
        case when pickup_datetime is null then 'null_pickup_datetime' end,
        case when dropoff_datetime is null then 'null_dropoff_datetime' end,
        case when pickup_datetime is not null and dropoff_datetime < pickup_datetime then 'dropoff_before_pickup' end,
        case when pickup_datetime is not null and dropoff_datetime is not null
                  and unix_timestamp(dropoff_datetime) - unix_timestamp(pickup_datetime) > {{ var('max_trip_duration_hours') }} * 3600
             then 'trip_duration_over_24h' end,
        case when pickup_datetime is not null and
                  (pickup_datetime < cast('{{ var("pickup_month_start") }}' as timestamp)
                   or pickup_datetime >= cast('{{ var("pickup_month_end") }}' as timestamp))
             then 'pickup_outside_january_2024' end,
        case when trip_distance < 0 then 'negative_trip_distance' end,
        case when trip_distance > {{ var('absurd_trip_distance_miles') }} then 'absurd_trip_distance' end,
        case when pickup_location_id is null or matched_pickup_location_id is null then 'null_or_missing_pickup_location' end,
        case when dropoff_location_id is null or matched_dropoff_location_id is null then 'null_or_missing_dropoff_location' end
    ), rule_code -> rule_code is not null) as rule_violations,
    filter(array(
        case when trip_distance = 0 then 'zero_trip_distance' end,
        case when passenger_count is null or passenger_count = 0 then 'null_or_zero_passenger_count' end,
        case when fare_amount < 0 then 'negative_fare_amount' end,
        case when total_amount < 0 then 'negative_total_amount' end,
        case when tip_amount < 0 then 'negative_tip_amount' end,
        case when tolls_amount < 0 then 'negative_tolls_amount' end
    ), flag_code -> flag_code is not null) as quality_flags
from located
