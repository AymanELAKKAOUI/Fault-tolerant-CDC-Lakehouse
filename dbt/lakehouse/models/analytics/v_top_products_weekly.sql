with weekly as (
    select date_trunc('week', order_date) as week, product_id, category,
           sum(quantity) as units, sum(price_cents) as revenue_cents
    from {{ ref('fact_order_lines') }}
    where status not in ('canceled', 'unavailable')
    group by 1, 2, 3
),
ranked as (
    select *, rank() over (partition by week order by revenue_cents desc) as rank_in_week
    from weekly
)
select r.week, r.rank_in_week, r.product_id, d.description, r.category, r.units, r.revenue_cents / 100.0 as revenue
from ranked as r
left join {{ ref('dim_product') }} as d on d.product_id = r.product_id
where r.rank_in_week <= 10
