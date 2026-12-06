with silver as (
    select order_id
    from {{ source('olist_silver_db', 'silver_orders') }}
),

gold as (
    select order_id
    from {{ ref('fct_orders') }}
)



select
    coalesce(silver.order_id, gold.order_id) as order_id,
    case
        when gold.order_id is null then 'missing in gold'
        else 'only in gold'
    end as issue

from silver
full outer join gold
    on silver.order_id = gold.order_id

where silver.order_id is null
   or gold.order_id is null