with items_by_order as (
    select
        order_id,
        count(*) as item_count,
        sum(total_item_value) as total_item_value
    from {{ ref('fct_order_items') }}
    group by order_id
),

orders_summary as (
    select
        order_id,
        item_count,
        total_order_cost
    from {{ ref('fct_orders') }}
)

select
    coalesce(o.order_id, i.order_id) as order_id,
    coalesce(o.item_count, 0) as orders_item_count,
    coalesce(i.item_count, 0) as items_row_count,
    coalesce(o.total_order_cost, 0) as orders_total_cost,
    coalesce(i.total_item_value, 0) as items_total_value
from orders_summary as o
full outer join items_by_order as i
    on o.order_id = i.order_id
where
    coalesce(o.item_count, 0) != coalesce(i.item_count, 0)
    or abs(coalesce(o.total_order_cost, 0) - coalesce(i.total_item_value, 0)) > 0.01
