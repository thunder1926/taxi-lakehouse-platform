{{ config(materialized='incremental', incremental_strategy='merge', unique_key='event_id', file_format='iceberg') }}

select *
from {{ ref('stg_trips') }}
where size(rule_violations) > 0
{% if is_incremental() %}
  {% if var('window_start', none) and var('window_end', none) %}
    -- window vars provided: stg_trips already carries only the windowed rows to merge
  {% else %}
    and ingested_at >= (select max(ingested_at) - interval 7 days from {{ this }})
  {% endif %}
{% endif %}
