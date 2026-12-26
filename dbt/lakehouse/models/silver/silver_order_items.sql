{{ config(unique_key=['order_id', 'item_no']) }}
{{ silver_dedup('order_items', ['order_id', 'item_no'],
   ['order_id', 'item_no', 'product_id', 'seller_id', 'quantity', 'price_cents', 'freight_cents']) }}
