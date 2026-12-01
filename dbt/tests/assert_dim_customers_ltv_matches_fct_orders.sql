with dim_ltv as (
    select coalesce(sum(lifetime_spend), 0) as total_customer_ltv
    from {{ ref('dim_customers') }}
),

fct_payments as (
    select coalesce(sum(total_payment_value), 0) as total_orders_payment
    from {{ ref('fct_orders') }}
)

select
    d.total_customer_ltv,
    f.total_orders_payment,
    abs(d.total_customer_ltv - f.total_orders_payment) as diff_amount
from dim_ltv as d
cross join fct_payments as f
where abs(d.total_customer_ltv - f.total_orders_payment) > 0.01
