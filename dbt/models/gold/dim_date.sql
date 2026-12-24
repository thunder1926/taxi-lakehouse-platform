{{ config(materialized='table', file_format='iceberg') }}

-- dim_date spine is bounded by the documented data period from dbt_project.yml vars
-- (pickup_month_start = 2024-01-01, pickup_month_end = 2024-02-01 exclusive).
-- The previous version derived bounds from stg_trips.pickup_datetime, which included
-- outlier rows whose pickup date was far outside January 2024 (quarantined for
-- pickup_outside_january_2024 but still present in stg_trips before quarantine routing).
-- That produced a ~21-year / 7,703-row spine. The correct spine is 31 rows: 2024-01-01
-- through 2024-01-31. See docs/DECISIONS.md, Phase 4 section, dim_date fix.
with date_spine as (
    select explode(
        sequence(
            to_date('{{ var("pickup_month_start") }}'),
            date_sub(to_date('{{ var("pickup_month_end") }}'), 1),
            interval 1 day
        )
    ) as date_day
)
select
    cast(date_format(date_day, 'yyyyMMdd') as int) as date_key,
    date_day,
    year(date_day) as year,
    quarter(date_day) as quarter,
    month(date_day) as month,
    dayofmonth(date_day) as day_of_month,
    dayofweek(date_day) as day_of_week,
    date_format(date_day, 'EEEE') as day_name,
    date_format(date_day, 'MMMM') as month_name,
    case when dayofweek(date_day) in (1, 7) then true else false end as is_weekend
from date_spine
