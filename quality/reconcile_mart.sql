with counts as (
    select
        (select count(*) from {{ ref('fact_trip') }}) as fact_rows,
        (select coalesce(sum(trip_count), 0) from {{ ref('mart_daily_zone') }}) as mart_rows
)
select * from counts where fact_rows <> mart_rows
