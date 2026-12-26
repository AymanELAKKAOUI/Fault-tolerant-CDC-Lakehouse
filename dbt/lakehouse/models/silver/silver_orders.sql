{{ config(unique_key='order_id', properties={"partitioning": "ARRAY['day(purchased_at)']"}) }}
{{ silver_dedup('orders', ['order_id'],
   ['order_id', 'customer_id', 'status', 'purchased_at', 'approved_at', 'delivered_at',
    'estimated_delivery_at', 'total_cents', 'item_count', 'run_id']) }}
