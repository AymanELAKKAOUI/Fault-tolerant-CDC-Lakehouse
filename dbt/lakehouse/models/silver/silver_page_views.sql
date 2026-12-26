{{ config(unique_key='view_id', properties={"partitioning": "ARRAY['day(viewed_at)']"}) }}
{{ silver_dedup('page_views', ['view_id'],
   ['view_id', 'session_id', 'customer_id', 'product_id', 'page', 'referrer', 'device', 'viewed_at', 'run_id']) }}
