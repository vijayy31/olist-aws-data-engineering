{{ config(materialized='view') }}

select
    o.purchase_month,
    coalesce(c.customer_state, 'UNKNOWN') as customer_state,
    count(*) as order_count,
    sum(o.merchandise_total_brl) as merchandise_total_brl,
    sum(o.freight_total_brl) as freight_total_brl,
    sum(o.payment_total_brl) as payment_total_brl

from {{ ref('fct_orders') }} as o
left join {{ ref('dim_customers') }} as c
    on o.customer_id = c.customer_id
group by 1, 2

order by 6 desc