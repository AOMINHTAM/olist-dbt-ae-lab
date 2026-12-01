with stg_order_items as (
    select * from {{ source('raw_data', 'order_items') }}
),

rename as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        price + freight_value as total_item_value
    from stg_order_items
)

select * from rename
