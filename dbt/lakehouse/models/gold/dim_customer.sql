select customer_id, customer_unique_id, city, state, zip_prefix, created_at, run_id is not null as is_generated
from {{ ref('silver_customers') }}
where not is_deleted
