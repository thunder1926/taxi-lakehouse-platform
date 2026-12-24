with expected as (
    select 'valid' as event_id, cast(array() as array<string>) as rule_violations, cast(array() as array<string>) as quality_flags union all
    select 'null_pickup', array('null_pickup_datetime'), cast(array() as array<string>) union all
    select 'null_dropoff', array('null_dropoff_datetime'), cast(array() as array<string>) union all
    select 'dropoff_before', array('dropoff_before_pickup'), cast(array() as array<string>) union all
    select 'duration_over_24h', array('trip_duration_over_24h'), cast(array() as array<string>) union all
    select 'outside_january', array('pickup_outside_january_2024'), cast(array() as array<string>) union all
    select 'negative_fare', cast(array() as array<string>), array('negative_fare_amount') union all
    select 'negative_total', cast(array() as array<string>), array('negative_total_amount') union all
    select 'negative_tip', cast(array() as array<string>), array('negative_tip_amount') union all
    select 'negative_tolls', cast(array() as array<string>), array('negative_tolls_amount') union all
    select 'nonpositive_distance', cast(array() as array<string>), array('zero_trip_distance') union all
    select 'absurd_distance', array('absurd_trip_distance'), cast(array() as array<string>) union all
    select 'zero_passengers', cast(array() as array<string>), array('null_or_zero_passenger_count') union all
    select 'missing_pickup_zone', array('null_or_missing_pickup_location'), cast(array() as array<string>) union all
    select 'missing_dropoff_zone', array('null_or_missing_dropoff_location'), cast(array() as array<string>)
)
select event_id, rule_violations, quality_flags from expected
