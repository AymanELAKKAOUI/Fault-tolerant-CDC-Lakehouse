{# Visits per day and how far they got: product page -> cart -> checkout -> order confirmed. #}
with visits as (
    select
        cast(min(viewed_at) as date)   as visit_date,
        session_id,
        bool_or(page = 'product')      as saw_product,
        bool_or(page = 'cart')         as reached_cart,
        bool_or(page = 'checkout')     as reached_checkout,
        bool_or(page = 'confirmation') as ordered
    from {{ ref('silver_page_views') }}
    where not is_deleted and page <> '__probe'
    group by session_id
)
select
    visit_date,
    count(*)                                              as sessions,
    count_if(saw_product)                                 as product_sessions,
    count_if(reached_cart)                                as cart_sessions,
    count_if(reached_checkout)                            as checkout_sessions,
    count_if(ordered)                                     as ordering_sessions,
    round(100.0 * count_if(ordered) / count(*), 2)        as conversion_pct
from visits
group by 1
