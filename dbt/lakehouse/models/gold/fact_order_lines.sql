{# Grain: one order line. The fact table of the star schema (DDIA ch. 3, p. 110). #}
{{ config(properties={"partitioning": "ARRAY['day(order_date)']"}) }}
select
    i.order_id,
    i.item_no,
    o.customer_id,
    coalesce(c.state, '??')         as state,          -- the customer's country
    i.product_id,
    coalesce(p.category, 'unknown') as category,
    i.seller_id,
    o.status,
    o.purchased_at,
    cast(o.purchased_at as date)    as order_date,
    i.quantity,
    i.price_cents,
    i.freight_cents,
    o.run_id is not null            as is_generated
from {{ ref('silver_order_items') }} as i
join {{ ref('silver_orders') }} as o on o.order_id = i.order_id
left join {{ ref('silver_customers') }} as c on c.customer_id = o.customer_id
left join {{ ref('silver_products') }} as p on p.product_id = i.product_id
where not i.is_deleted and not o.is_deleted
