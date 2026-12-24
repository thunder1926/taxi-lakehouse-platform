{{ config(materialized='table', file_format='iceberg') }}

select cast(rate_code as bigint) as rate_code_key, description
from {{ ref('rate_code') }}
