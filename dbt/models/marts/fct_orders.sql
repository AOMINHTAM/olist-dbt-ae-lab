{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with orders as (
    select * from {{ ref('stg_orders') }}
),

customers as (
    select * from {{ ref('stg_customers') }}
),

order_items_agg as (
    select * from {{ ref('int_order_items_agg') }}
),

order_payments_agg as (
    select * from {{ ref('int_order_payments_agg') }}
),

order_reviews_agg as (
    select * from {{ ref('int_order_reviews_agg') }}
),

final as (
    select
        -- 1. Khóa chính & Khóa ngoại
        cast(o.order_id as varchar) as order_id,
        cast(o.customer_id as varchar) as customer_id,
        cast(c.customer_unique_id as varchar) as customer_unique_id,

        -- 2. Trạng thái & Mốc thời gian
        cast(o.order_status as varchar) as order_status,
        cast(o.order_purchase_timestamp as timestamp) as order_purchase_timestamp,
        cast(o.order_approved_at as timestamp) as order_approved_at,
        cast(o.order_delivered_carrier_date as timestamp) as order_delivered_carrier_date,
        cast(o.order_delivered_customer_date as timestamp) as order_delivered_customer_date,
        cast(o.order_estimated_delivery_date as timestamp) as order_estimated_delivery_date,

        -- 3. Chỉ số đơn hàng & thanh toán
        cast(coalesce(oi.item_count, 0) as bigint) as item_count,
        cast(coalesce(oi.total_price, 0) as double) as total_price,
        cast(coalesce(oi.total_freight_value, 0) as double) as total_freight_value,
        cast(coalesce(oi.total_order_cost, 0) as double) as total_order_cost,
        cast(coalesce(op.total_payment_value, 0) as double) as total_payment_value,
        cast(coalesce(op.max_installments, 0) as bigint) as max_installments,
        cast(op.primary_payment_type as varchar) as primary_payment_type,

        -- 4. Chỉ số đánh giá
        cast(coalesce(orv.review_count, 0) as bigint) as review_count,
        cast(orv.avg_review_score as double) as avg_review_score,
        cast(orv.latest_review_date as timestamp) as latest_review_date,

        -- 5. SLA giao hàng (đảo thứ tự khớp 100% với _fct_orders.yml)
        cast(
            case
                when o.order_delivered_customer_date is null then 'Pending Delivery'
                when datediff('day', o.order_estimated_delivery_date, o.order_delivered_customer_date) > 0
                    then 'Delayed'
                else 'On Time'
            end as varchar
        ) as delivery_status,

        cast(
            case
                when o.order_delivered_customer_date is null then null
                else datediff('day', o.order_estimated_delivery_date, o.order_delivered_customer_date)
            end as bigint
        ) as delay_days,

        cast(
            case
                when o.order_delivered_customer_date is null then null
                when datediff('day', o.order_estimated_delivery_date, o.order_delivered_customer_date) > 0
                    then true
                else false
            end as boolean
        ) as is_delayed
    from orders as o
    left join customers as c
        on o.customer_id = c.customer_id
    left join order_items_agg as oi
        on o.order_id = oi.order_id
    left join order_payments_agg as op
        on o.order_id = op.order_id
    left join order_reviews_agg as orv
        on o.order_id = orv.order_id
)

select f.*
from final as f
{% if is_incremental() %}
    left join {{ this }} as tgt
        on f.order_id = tgt.order_id
    where
        tgt.order_id is null
        or f.order_status is distinct from tgt.order_status
        or f.total_price is distinct from tgt.total_price
        or f.total_freight_value is distinct from tgt.total_freight_value
        or f.total_order_cost is distinct from tgt.total_order_cost
        or f.total_payment_value is distinct from tgt.total_payment_value
        or f.max_installments is distinct from tgt.max_installments
        or f.primary_payment_type is distinct from tgt.primary_payment_type
        or f.review_count is distinct from tgt.review_count
        or f.avg_review_score is distinct from tgt.avg_review_score
        or f.latest_review_date is distinct from tgt.latest_review_date
        or f.delay_days is distinct from tgt.delay_days
        or f.is_delayed is distinct from tgt.is_delayed
        or f.delivery_status is distinct from tgt.delivery_status
        or f.item_count is distinct from tgt.item_count
        or f.order_approved_at is distinct from tgt.order_approved_at
        or f.order_purchase_timestamp is distinct from tgt.order_purchase_timestamp
        or f.order_delivered_carrier_date is distinct from tgt.order_delivered_carrier_date
        or f.order_delivered_customer_date is distinct from tgt.order_delivered_customer_date
        or f.order_estimated_delivery_date is distinct from tgt.order_estimated_delivery_date
{% endif %}
