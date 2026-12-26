{# Revenue and orders over several periods ending now: live data and the (date-shifted) Online Retail II history together. #}
with f as (
    select order_id, purchased_at, price_cents
    from {{ ref('fact_order_lines') }}
    where status not in ('canceled', 'unavailable')
),
periods as (
    select * from (values
        ('1. last 24 h',      current_timestamp - interval '24' hour, current_timestamp),
        ('2. previous 24 h',  current_timestamp - interval '48' hour, current_timestamp - interval '24' hour),
        ('3. last 7 days',    current_timestamp - interval '7' day,   current_timestamp),
        ('4. previous 7 days',current_timestamp - interval '14' day,  current_timestamp - interval '7' day),
        ('5. month to date',  date_trunc('month', current_timestamp), current_timestamp),
        ('6. last 30 days',   current_timestamp - interval '30' day,  current_timestamp),
        ('7. last 365 days',  current_timestamp - interval '365' day, current_timestamp)
    ) as p (period, period_start, period_end)
)
select
    p.period,
    cast(p.period_start as timestamp(6) with time zone) as period_start,   -- Iceberg views only store precision 6
    cast(p.period_end as timestamp(6) with time zone)   as period_end,
    count(distinct f.order_id)            as orders,
    coalesce(sum(f.price_cents), 0) / 100.0 as revenue
from periods as p
left join f on f.purchased_at >= p.period_start and f.purchased_at < p.period_end
group by 1, 2, 3
