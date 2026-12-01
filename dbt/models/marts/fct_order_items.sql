{{
    config(
        materialized='incremental',
        unique_key='order_item_key',
        incremental_strategy='delete+insert',
        on_schema_change='sync_all_columns'
    )
}}
with order_items as (
    select * from {{ ref('stg_order_items') }}
),

orders as (
    select * from {{ ref('fct_orders') }}
),

final as (
    select
        oi.order_id || '_' || cast(oi.order_item_id as varchar) as order_item_key,
        oi.order_id,
        oi.order_item_id,
        oi.product_id,
        oi.seller_id,
        o.customer_unique_id,
        o.order_status,
        o.order_purchase_timestamp,
        oi.shipping_limit_date,
        oi.price,
        oi.freight_value,
        oi.total_item_value
    from order_items as oi
    left join orders as o
        on oi.order_id = o.order_id
)

select f.*
from final as f
{% if is_incremental() %}
    left join {{ this }} as tgt
        on f.order_item_key = tgt.order_item_key
    where
        tgt.order_item_key is null
        or f.customer_unique_id is distinct from tgt.customer_unique_id
        or f.order_status is distinct from tgt.order_status
        or f.order_purchase_timestamp is distinct from tgt.order_purchase_timestamp
        or f.shipping_limit_date is distinct from tgt.shipping_limit_date
        or f.price is distinct from tgt.price
        or f.freight_value is distinct from tgt.freight_value
        or f.total_item_value is distinct from tgt.total_item_value
{% endif %}
