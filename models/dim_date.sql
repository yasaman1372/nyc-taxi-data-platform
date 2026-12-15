with bounds as (
    select min(pickup_date) as first_date, max(pickup_date) as last_date
    from {{ ref('fact_trip') }}
)
select
    g.day::date as date_day,
    year(g.day) as calendar_year,
    month(g.day) as calendar_month,
    isodow(g.day) as weekday_iso
from bounds
cross join lateral generate_series(first_date, last_date, interval '1 day') as g(day)
