{{ config(materialized='table', file_format='iceberg') }}

select cast(payment_type as bigint) as payment_type_key, description
from {{ ref('payment_type') }}
