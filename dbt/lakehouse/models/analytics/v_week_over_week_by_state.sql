with weekly as (
    select date_trunc('week', order_date) as week, state, sum(revenue_cents) as revenue_cents
    from {{ ref('agg_daily_sales') }}
    group by 1, 2
)
select
    week,
    state,
    revenue_cents / 100.0 as revenue,
    lag(revenue_cents) over (partition by state order by week) / 100.0 as previous_week_revenue,
    round(100.0 * (revenue_cents - lag(revenue_cents) over (partition by state order by week))
          / nullif(lag(revenue_cents) over (partition by state order by week), 0), 1) as change_pct
from weekly
