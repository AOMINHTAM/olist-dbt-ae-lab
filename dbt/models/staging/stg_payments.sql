with stg_payments as (
    select * from {{ source('raw_data', 'order_payments') }}
),

rename as (
    select
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        cast(payment_value as double) as payment_value
    from stg_payments
)

select * from rename
