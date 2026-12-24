{{ config(materialized='table', file_format='iceberg') }}

with ranked as (
    select
        *,
        row_number() over (partition by event_id order by kafka_partition asc, kafka_offset asc) as _event_rank
    from {{ source('bronze', 'taxi_trips_raw') }}
    {% if not var('demo_mode', false) and var('window_start', none) and var('window_end', none) %}
      {% if var('window_start') == 'outliers' %}
        where (to_date(tpep_pickup_datetime) < date '2024-01-01' or to_date(tpep_pickup_datetime) > date '2024-01-31' or tpep_pickup_datetime is null)
      {% else %}
        where to_date(tpep_pickup_datetime) >= date '{{ var("window_start") }}'
          and to_date(tpep_pickup_datetime) <= date '{{ var("window_end") }}'
      {% endif %}
    {% endif %}
), deduplicated as (
    select * from ranked where _event_rank = 1
), typed as (
    select
        event_id,
        cast(VendorID as int) as vendor_id,
        cast(tpep_pickup_datetime as timestamp) as pickup_datetime,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_datetime,
        cast(passenger_count as bigint) as passenger_count,
        cast(trip_distance as double) as trip_distance,
        coalesce(cast(RatecodeID as bigint), 99) as rate_code,
        store_and_fwd_flag,
        cast(PULocationID as int) as pickup_location_id,
        cast(DOLocationID as int) as dropoff_location_id,
        cast(payment_type as bigint) as payment_type,
        cast(fare_amount as double) as fare_amount,
        cast(extra as double) as extra,
        cast(mta_tax as double) as mta_tax,
        cast(tip_amount as double) as tip_amount,
        cast(tolls_amount as double) as tolls_amount,
        cast(improvement_surcharge as double) as improvement_surcharge,
        cast(total_amount as double) as total_amount,
        cast(congestion_surcharge as double) as congestion_surcharge,
        cast(Airport_fee as double) as airport_fee,
{% if var('demo_mode', false) %}
        cast(demo_partition_key as string) as demo_partition_key,
        {% endif %}
        cast(event_time as timestamp) as event_time,
        schema_version,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        kafka_timestamp,
        ingested_at,
        to_json(named_struct(
            'VendorID', VendorID,
            'tpep_pickup_datetime', tpep_pickup_datetime,
            'tpep_dropoff_datetime', tpep_dropoff_datetime,
            'passenger_count', passenger_count,
            'trip_distance', trip_distance,
            'RatecodeID', RatecodeID,
            'store_and_fwd_flag', store_and_fwd_flag,
            'PULocationID', PULocationID,
            'DOLocationID', DOLocationID,
            'payment_type', payment_type,
            'fare_amount', fare_amount,
            'extra', extra,
            'mta_tax', mta_tax,
            'tip_amount', tip_amount,
            'tolls_amount', tolls_amount,
            'improvement_surcharge', improvement_surcharge,
            'total_amount', total_amount,
            'congestion_surcharge', congestion_surcharge,
            'Airport_fee', Airport_fee,
            'event_id', event_id,
            'event_time', event_time,
            'schema_version', schema_version
        )) as original_values_json
    from deduplicated
), located as (
    select
        trips.*,
        pickup_zone.LocationID as matched_pickup_location_id,
        dropoff_zone.LocationID as matched_dropoff_location_id
    from typed trips
    left join {{ ref('taxi_zone_lookup') }} pickup_zone
        on trips.pickup_location_id = cast(pickup_zone.LocationID as int)
    left join {{ ref('taxi_zone_lookup') }} dropoff_zone
        on trips.dropoff_location_id = cast(dropoff_zone.LocationID as int)
)
select located.*, rules.rule_violations, rules.quality_flags
from located
inner join {{ ref('trip_quality_rules') }} rules using (event_id)
