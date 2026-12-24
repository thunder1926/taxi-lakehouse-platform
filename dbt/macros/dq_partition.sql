{% macro dq_partition_key(event_time_expr) -%}
{% if var('demo_mode', false) %}
coalesce(cast(demo_partition_key as string), 'outliers')
{% else %}
case
    when {{ event_time_expr }} is null
      or to_date({{ event_time_expr }}) < date '2024-01-01'
      or to_date({{ event_time_expr }}) > date '2024-01-31'
    then 'outliers'
    else cast(to_date({{ event_time_expr }}) as string)
end
{% endif %}
{%- endmacro %}

{% macro dq_partition_window_predicate(event_time_expr) -%}
{% if not var('demo_mode', false) and var('window_start', none) and var('window_end', none) %}
  {% if var('window_start') == 'outliers' %}
    and ({{ event_time_expr }} is null
      or to_date({{ event_time_expr }}) < date '2024-01-01'
      or to_date({{ event_time_expr }}) > date '2024-01-31')
  {% else %}
    and to_date({{ event_time_expr }}) = date '{{ var("window_start") }}'
  {% endif %}
{% endif %}
{%- endmacro %}