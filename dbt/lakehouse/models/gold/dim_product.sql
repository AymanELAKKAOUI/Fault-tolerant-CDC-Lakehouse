select product_id, description, category, weight_g, list_price_cents, stock
from {{ ref('silver_products') }}
where not is_deleted
