{{ config(materialized='table', file_format='iceberg') }}

select
    fact.pickup_date,
    zone.borough,
    count(*) as trip_count,
    cast(sum(cast(fact.fare_amount as decimal(20, 2))) as decimal(30, 2)) as fare_revenue,
    cast(sum(cast(fact.tip_amount as decimal(20, 2))) as decimal(30, 2)) as tip_revenue,
    cast(sum(cast(fact.tolls_amount as decimal(20, 2))) as decimal(30, 2)) as toll_revenue,
    cast(sum(cast(fact.total_amount as decimal(20, 2))) as decimal(30, 2)) as total_revenue
from {{ ref('fact_trips') }} fact
left join {{ ref('dim_zone') }} zone on fact.pickup_zone_key = zone.zone_id
group by fact.pickup_date, zone.borough
