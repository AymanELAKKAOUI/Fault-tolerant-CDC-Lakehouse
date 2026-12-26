{{ config(unique_key='customer_id') }}
{{ silver_dedup('customers', ['customer_id'],
   ['customer_id', 'customer_unique_id', 'city', 'state', 'zip_prefix', 'created_at', 'run_id']) }}
