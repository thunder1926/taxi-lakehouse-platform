with counts as (
    select
        (select count(distinct event_id) from {{ source('bronze', 'taxi_trips_raw') }}) as bronze_distinct_event_ids,
        (select count(*) from {{ ref('silver_trips') }}) as silver_rows,
        (select count(*) from {{ ref('silver_trips_quarantine') }}) as quarantine_rows
)
select *
from counts
where bronze_distinct_event_ids <> silver_rows + quarantine_rows
