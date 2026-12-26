-- Silver holds one row per (order_id, item_no)
select order_id, item_no, count(*) as copies
from {{ ref('silver_order_items') }}
group by 1, 2
having count(*) > 1
