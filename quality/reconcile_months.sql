with actual as (
    select source_month, count(*) as accepted_rows
    from {{ ref('fact_trip') }}
    group by source_month
)
select coalesce(a.source_month, b.source_month) as source_month
from {{ source('landing', 'load_audit') }} as a
full join actual as b using (source_month)
where a.accepted_rows is distinct from b.accepted_rows
   or a.input_rows is distinct from a.accepted_rows + a.rejected_rows
