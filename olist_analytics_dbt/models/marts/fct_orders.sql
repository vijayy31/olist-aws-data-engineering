{{ config(format='parquet') }}


select o.order_id,
        o.customer_id,
        o.order_status,
        o.order_purchase_timestamp,
        o.purchase_month,
        coalesce(i.item_count, 0) as item_count,
        i.merchandise_total_brl,
        i.freight_total_brl,
        coalesce(p.payment_entry_count, 0) as payment_entry_count,
        p.payment_total_brl

from {{ source('olist_silver_db', 'silver_orders') }} as o

left join {{ ref('int_order_item_totals') }} as i
on o.order_id = i.order_id

left join {{ ref('int_order_payment_totals') }} as p
on o.order_id = p.order_id