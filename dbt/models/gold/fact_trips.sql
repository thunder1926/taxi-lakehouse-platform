{{ config(materialized='incremental', incremental_strategy='merge', unique_key='event_id', file_format='iceberg', partition_by=['pickup_date']) }}

select
    trips.event_id,
    dates.date_key as pickup_date_key,
    pickup_zone.zone_id as pickup_zone_key,
    dropoff_zone.zone_id as dropoff_zone_key,
    payment.payment_type_key,
    rate.rate_code_key,
    to_date(trips.pickup_datetime) as pickup_date,
    trips.pickup_datetime,
    trips.dropoff_datetime,
    hour(trips.pickup_datetime) as pickup_hour,
    trips.passenger_count,
    trips.fare_amount,
    trips.tip_amount,
    trips.tolls_amount,
    trips.total_amount,
    trips.trip_distance,
    (unix_timestamp(trips.dropoff_datetime) - unix_timestamp(trips.pickup_datetime)) / 60.0 as duration_minutes,
    case when trips.fare_amount > 0 then trips.tip_amount / trips.fare_amount else cast(null as double) end as tip_pct,
    trips.ingested_at
from {{ ref('silver_trips') }} trips
inner join {{ ref('dq_partition_metrics') }} dq
    on dq.partition_key = {{ dq_partition_key('trips.event_time') }}
left join {{ ref('dim_date') }} dates on to_date(trips.pickup_datetime) = dates.date_day
left join {{ ref('dim_zone') }} pickup_zone on trips.pickup_location_id = pickup_zone.zone_id
left join {{ ref('dim_zone') }} dropoff_zone on trips.dropoff_location_id = dropoff_zone.zone_id
left join {{ ref('dim_payment_type') }} payment on trips.payment_type = payment.payment_type_key
left join {{ ref('dim_rate_code') }} rate on trips.rate_code = rate.rate_code_key
{% if var('demo_mode', false) %}
where trips.demo_partition_key = '{{ var("demo_partition_key") }}'
{% elif is_incremental() %}
  {% if var('window_start', none) and var('window_end', none) %}
    {% if var('window_start') == 'outliers' %}
      where (to_date(trips.pickup_datetime) < date '2024-01-01' or to_date(trips.pickup_datetime) > date '2024-01-31' or trips.pickup_datetime is null)
    {% else %}
      where to_date(trips.pickup_datetime) >= date '{{ var("window_start") }}'
        and to_date(trips.pickup_datetime) <= date '{{ var("window_end") }}'
    {% endif %}
  {% else %}
    where trips.ingested_at >= (select max(ingested_at) - interval 7 days from {{ this }})
  {% endif %}
{% endif %}
