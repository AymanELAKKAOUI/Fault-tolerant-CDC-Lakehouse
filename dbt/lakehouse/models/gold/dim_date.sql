select
    d                       as date_day,
    year(d)                 as year,
    month(d)                as month,
    week(d)                 as iso_week,
    day_of_week(d)          as iso_weekday,
    date_format(cast(d as timestamp), '%W') as weekday_name
from unnest(sequence(
    (select min(order_date) from {{ ref('fact_order_lines') }}),
    (select max(order_date) from {{ ref('fact_order_lines') }}),
    interval '1' day)) as t (d)
