{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if var('demo_mode', false) -%}
    {%- set schema_name = custom_schema_name | trim if custom_schema_name is not none else target.schema -%}
    {%- set schema_overrides = var('demo_target_schemas', {}) -%}
    {{ schema_overrides.get(schema_name, 'demo_' ~ schema_name) }}
  {%- elif custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}