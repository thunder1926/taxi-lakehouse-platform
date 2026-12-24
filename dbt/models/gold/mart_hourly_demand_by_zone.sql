{{ config(materialized='table', file_format='iceberg') }}

select
    fact.pickup_date,
    fact.pickup_hour,
    fact.pickup_zone_key as zone_id,
    zone.borough,
    zone.zone_name,
    count(*) as trip_count
from {{ ref('fact_trips') }} fact
left join {{ ref('dim_zone') }} zone on fact.pickup_zone_key = zone.zone_id
group by fact.pickup_date, fact.pickup_hour, fact.pickup_zone_key, zone.borough, zone.zone_name
