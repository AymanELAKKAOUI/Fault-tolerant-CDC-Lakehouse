{{ config(unique_key='product_id') }}
{{ silver_dedup('products', ['product_id'],
   ['product_id', 'description', 'category', 'weight_g', 'list_price_cents', 'stock', 'updated_at']) }}
