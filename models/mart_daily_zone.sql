select
    d.date_day as trip_date,
    f.pickup_hour,
    z.zone_id as pickup_zone_id,
    z.borough,
    z.zone_name,
    count(*) as trip_count,
    sum(f.fare_amount) as fare_sum,
    avg(f.fare_amount) as average_fare,
    avg(f.duration_minutes) as average_duration_minutes
from {{ ref('fact_trip') }} as f
join {{ ref('dim_date') }} as d on f.pickup_date = d.date_day
join {{ ref('dim_zone') }} as z on f.pickup_zone_id = z.zone_id
group by d.date_day, f.pickup_hour, z.zone_id, z.borough, z.zone_name
