
select
    order_id,
    count(*) as payment_entry_count,
    sum(payment_value) as payment_total_brl
from {{ source('olist_silver_db', 'silver_order_payments') }}
group by order_id