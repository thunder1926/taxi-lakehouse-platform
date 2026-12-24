select *
from {{ ref('dq_partition_metrics') }}
where classified_rows < 0
   or bronze_distinct_event_ids < 0
   or silver_rows < 0
   or quarantine_rows < 0
   or silver_plus_quarantine_rows <> bronze_distinct_event_ids
   or quarantine_rate < 0 or quarantine_rate > 1
   or flag_rate_zero_trip_distance < 0 or flag_rate_zero_trip_distance > 1
   or flag_rate_null_or_zero_passenger_count < 0 or flag_rate_null_or_zero_passenger_count > 1
   or flag_rate_negative_fare_amount < 0 or flag_rate_negative_fare_amount > 1
   or flag_rate_negative_total_amount < 0 or flag_rate_negative_total_amount > 1
   or flag_rate_negative_tip_amount < 0 or flag_rate_negative_tip_amount > 1
   or flag_rate_negative_tolls_amount < 0 or flag_rate_negative_tolls_amount > 1
   or null_rate_pickup_datetime < 0 or null_rate_pickup_datetime > 1
   or null_rate_dropoff_datetime < 0 or null_rate_dropoff_datetime > 1
   or null_rate_pickup_location_id < 0 or null_rate_pickup_location_id > 1
   or null_rate_dropoff_location_id < 0 or null_rate_dropoff_location_id > 1
   or null_rate_payment_type < 0 or null_rate_payment_type > 1
