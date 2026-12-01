select
    order_id,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    delay_days,
    is_delayed,
    delivery_status
from {{ ref('fct_orders') }}
where
    delivery_status is null
    or delivery_status not in ('Pending Delivery', 'On Time', 'Delayed')
    or (
        delivery_status = 'Pending Delivery'
        and (
            order_delivered_customer_date is not null
            or is_delayed is not null
            or delay_days is not null
        )
    )
    or (
        delivery_status = 'Delayed'
        and (
            order_delivered_customer_date is null
            or is_delayed is distinct from true
            or delay_days is null
            or delay_days <= 0
        )
    )
    or (
        delivery_status = 'On Time'
        and (
            order_delivered_customer_date is null
            or is_delayed is distinct from false
            or delay_days is null
            or delay_days > 0
        )
    )
