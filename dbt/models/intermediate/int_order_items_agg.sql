with source_data as (
    select * from {{ ref('stg_order_items') }}
),

aggregated as (
    select
        order_id,
        count(*) as item_count,
        sum(price) as total_price,
        sum(freight_value) as total_freight_value,
        sum(total_item_value) as total_order_cost
    from source_data
    group by order_id
)

select * from aggregated
