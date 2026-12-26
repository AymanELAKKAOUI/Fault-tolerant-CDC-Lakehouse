-- Every live order line belongs to a live order.
-- orders and order_items arrive through separate Kafka topics and the sink commits each table on its own,
-- so for a few minutes a new line can reach Silver before its order (eventual consistency between topics).
-- Only lines older than 15 minutes must have their order.
select i.order_id, i.item_no
from {{ ref('silver_order_items') }} as i
left join {{ ref('silver_orders') }} as o on o.order_id = i.order_id and not o.is_deleted
where not i.is_deleted and o.order_id is null
  and i.ingested_at < current_timestamp - interval '15' minute
