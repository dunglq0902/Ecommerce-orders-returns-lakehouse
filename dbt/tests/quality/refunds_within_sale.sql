with refunded as (
    select order_item_id,
        sum(cast(return_quantity as bigint)) as returned_quantity,
        sum(refund_amount_vnd) as refunded_amount
    from {{ ref('silver_returns') }}
    where status = 'refunded' and deleted_at is null
    group by order_item_id
)
select r.*, i.quantity, i.line_amount_vnd
from refunded r
join {{ ref('silver_order_items') }} i on i.order_item_id = r.order_item_id
where r.returned_quantity > i.quantity or r.refunded_amount > i.line_amount_vnd
