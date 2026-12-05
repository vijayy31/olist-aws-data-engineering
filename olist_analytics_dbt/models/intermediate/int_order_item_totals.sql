select
    order_id,
    count(*) as item_count,
    sum(price) as merchandise_total_brl,
    sum(freight_value) as freight_total_brl
from {{ source('olist_silver_db', 'silver_order_items') }}
group by order_id