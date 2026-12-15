select
    source_month || ':' || source_row::varchar as trip_key,
    source_month,
    pickup_at,
    dropoff_at,
    pickup_at::date as pickup_date,
    date_part('hour', pickup_at)::integer as pickup_hour,
    pickup_zone_id,
    dropoff_zone_id,
    distance_miles,
    fare_amount,
    total_amount,
    congestion_fee,
    date_diff('microsecond', pickup_at, dropoff_at) / 60000000.0 as duration_minutes
from {{ source('landing', 'staged_trips') }}
where rejection_reason is null
