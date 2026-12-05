with silver as (
    select
        order_id,
        count(*) as payment_count,
        sum(payment_value) as payment_total
    from {{ source('olist_silver_db', 'silver_order_payments') }}
    group by order_id
),

gold as (
    select
        order_id,
        payment_entry_count as payment_count,
        payment_total_brl as payment_total
    from {{ ref('fct_orders') }}
)

select
    coalesce(s.order_id, g.order_id) as order_id,
    s.payment_count as silver_count,
    g.payment_count as gold_count,
    s.payment_total as silver_total,
    g.payment_total as gold_total
from silver s
full outer join gold g on s.order_id = g.order_id
where coalesce(s.payment_count, 0) is distinct from g.payment_count
   or s.payment_total is distinct from g.payment_total