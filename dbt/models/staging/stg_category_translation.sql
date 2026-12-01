with stg_category_translation as (
    select * from {{ source('raw_data', 'product_category_name_translation') }}
),

rename as (
    select
        product_category_name,
        product_category_name_english
    from stg_category_translation
)

select * from rename
