{# Pre-aggregated sales per day, country (state column) and category: a materialized aggregate (DDIA ch. 4, p. 194). #}
select
    order_date,
    state,
    category,
    count(distinct order_id) as orders,
    count(*)                 as items,
    sum(quantity)            as units,
    sum(price_cents)         as revenue_cents,
    sum(freight_cents)       as freight_cents
from {{ ref('fact_order_lines') }}
where status not in ('canceled', 'unavailable')
group by 1, 2, 3
