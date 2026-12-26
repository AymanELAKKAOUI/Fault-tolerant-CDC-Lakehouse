select
    date_trunc('hour', viewed_at)  as hour,
    count(*)                       as views,
    count(distinct session_id)     as sessions,
    count_if(page = 'product')     as product_views,
    count_if(customer_id is null)  as anonymous_views
from {{ ref('silver_page_views') }}
where not is_deleted and page <> '__probe'
group by 1
