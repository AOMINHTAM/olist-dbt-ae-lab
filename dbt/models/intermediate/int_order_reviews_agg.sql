with source_data as (
    select * from {{ ref('stg_reviews') }}
),

aggregated as (
    select
        order_id,
        count(*) as review_count,
        avg(review_score) as avg_review_score,
        max(review_creation_date) as latest_review_date
    from source_data
    group by order_id
)

select * from aggregated
