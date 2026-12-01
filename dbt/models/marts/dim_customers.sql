{{
    config(
        materialized='incremental',
        unique_key='customer_unique_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}
with customers as (
    select * from {{ ref('stg_customers') }}
),

orders as (
    select * from {{ ref('stg_orders') }}
),

order_payments_agg as (
    select * from {{ ref('int_order_payments_agg') }}
),

customer_orders as (
    select
        c.customer_unique_id,
        c.customer_id,
        c.zip_code,
        c.city,
        c.state,
        o.order_id,
        o.order_purchase_timestamp,
        coalesce(op.total_payment_value, 0) as total_payment_value
    from customers as c
    left join orders as o
        on c.customer_id = o.customer_id
    left join order_payments_agg as op
        on o.order_id = op.order_id
),

ranked_addresses as (
    select
        customer_unique_id,
        zip_code,
        city,
        state,
        row_number() over (
            partition by customer_unique_id
            order by order_purchase_timestamp desc nulls last, order_id desc nulls last, customer_id desc
        ) as rn
    from customer_orders
),

latest_address as (
    select
        customer_unique_id,
        zip_code,
        city,
        state
    from ranked_addresses
    where rn = 1
),

customer_metrics as (
    select
        customer_unique_id,
        min(order_purchase_timestamp) as first_order_date,
        max(order_purchase_timestamp) as most_recent_order_date,
        count(distinct order_id) as total_orders,
        sum(total_payment_value) as lifetime_spend
    from customer_orders
    group by customer_unique_id
),

final as (
    select
        cast(la.customer_unique_id as varchar) as customer_unique_id,
        cast(la.zip_code as varchar) as zip_code,
        cast(la.city as varchar) as city,
        cast(la.state as varchar) as state,
        cast(cm.first_order_date as timestamp) as first_order_date,
        cast(cm.most_recent_order_date as timestamp) as most_recent_order_date,
        cast(cm.total_orders as bigint) as total_orders,
        cast(cm.lifetime_spend as double) as lifetime_spend,
        cast(
            case
                when cm.total_orders > 1 then 'Returning Customer'
                else 'One-time Customer'
            end as varchar
        ) as customer_segment
    from latest_address as la
    inner join customer_metrics as cm
        on la.customer_unique_id = cm.customer_unique_id
)

select f.*
from final as f
{% if is_incremental() %}
    left join {{ this }} as curr
        on f.customer_unique_id = curr.customer_unique_id
    where
        curr.customer_unique_id is null
        or f.zip_code is distinct from curr.zip_code
        or f.city is distinct from curr.city
        or f.state is distinct from curr.state
        or f.first_order_date is distinct from curr.first_order_date
        or f.most_recent_order_date is distinct from curr.most_recent_order_date
        or f.total_orders is distinct from curr.total_orders
        or f.lifetime_spend is distinct from curr.lifetime_spend
        or f.customer_segment is distinct from curr.customer_segment
{% endif %}
