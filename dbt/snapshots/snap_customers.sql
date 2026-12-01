{% snapshot snap_customers %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_unique_id',
        strategy='check',
        check_cols=['city', 'state', 'zip_code', 'customer_segment']
    )
}}

    select
        customer_unique_id,
        city,
        state,
        zip_code,
        customer_segment
    from {{ ref('dim_customers') }}

{% endsnapshot %}
