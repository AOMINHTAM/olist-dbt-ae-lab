with marts_revenue as (
    select coalesce(sum(total_order_cost), 0) as total_marts_cost
    from {{ ref('fct_orders') }}
),

staging_revenue as (
    select coalesce(sum(total_item_value), 0) as total_staging_value
    from {{ ref('stg_order_items') }}
)

select
    m.total_marts_cost,
    s.total_staging_value,
    abs(m.total_marts_cost - s.total_staging_value) as diff_amount
from marts_revenue as m
cross join staging_revenue as s
where abs(m.total_marts_cost - s.total_staging_value) > 0.01
