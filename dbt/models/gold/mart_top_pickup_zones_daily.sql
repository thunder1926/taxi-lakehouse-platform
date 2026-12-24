{{ config(materialized='table', file_format='iceberg') }}

with daily as (
    select
        fact.pickup_date,
        fact.pickup_zone_key as zone_id,
        zone.borough,
        zone.zone_name,
        count(*) as trip_count
    from {{ ref('fact_trips') }} fact
    left join {{ ref('dim_zone') }} zone on fact.pickup_zone_key = zone.zone_id
    group by fact.pickup_date, fact.pickup_zone_key, zone.borough, zone.zone_name
), ranked as (
    select *, row_number() over (partition by pickup_date order by trip_count desc, zone_id asc) as zone_rank
    from daily
)
select pickup_date, zone_id, borough, zone_name, trip_count, zone_rank
from ranked where zone_rank <= 10
