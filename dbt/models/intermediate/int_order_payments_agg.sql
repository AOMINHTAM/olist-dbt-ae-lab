with payments as (
    select * from {{ ref('stg_payments') }}
),

-- Nhánh 1: Tổng hợp toàn đơn (1 dòng / order_id)
order_totals as (
    select
        order_id,
        sum(payment_value) as total_payment_value,
        max(payment_installments) as max_installments
    from payments
    group by order_id
),

-- Nhánh 2a: Cộng tiền theo từng loại thanh toán trong mỗi đơn
payment_by_type as (
    select
        order_id,
        payment_type,
        sum(payment_value) as type_value,
        min(payment_sequential) as first_seq
    from payments
    group by order_id, payment_type
),

-- Nhánh 2b: Xếp hạng để tìm loại thanh toán nhiều tiền nhất
ranked_payments as (
    select
        order_id,
        payment_type as primary_payment_type,
        row_number() over (
            partition by order_id
            order by type_value desc, first_seq asc, payment_type asc
        ) as rn
    from payment_by_type
)

-- Ghép Nhánh 1 + Nhánh 2 (chỉ lấy hạng 1)
select
    ot.order_id,
    ot.total_payment_value,
    ot.max_installments,
    rp.primary_payment_type
from order_totals as ot
inner join ranked_payments as rp
    on ot.order_id = rp.order_id
where rp.rn = 1
