with stg_customers as (
    select * from {{ source('raw_data', 'customers') }}
),

rename as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix as zip_code,
        customer_city as city,
        customer_state as state
    from stg_customers
)

select * from rename
