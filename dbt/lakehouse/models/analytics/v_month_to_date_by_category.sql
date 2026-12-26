{# This month so far against the same days of last month, per category. #}
with bounds as (
    select date_trunc('month', current_date) as this_start,
           current_date                      as this_end,
           date_trunc('month', current_date) - interval '1' month as last_start,
           current_date - interval '1' month as last_end
)
select
    s.category,
    sum(case when s.order_date >= b.this_start and s.order_date <= b.this_end then s.revenue_cents else 0 end) / 100.0 as this_month_to_date,
    sum(case when s.order_date >= b.last_start and s.order_date <= b.last_end then s.revenue_cents else 0 end) / 100.0 as last_month_same_days
from {{ ref('agg_daily_sales') }} as s
cross join bounds as b
group by 1
