with refunded_per_line as (
    select order_item_id,
        sum(cast(return_quantity as bigint)) as returned_quantity,
        sum(refund_amount_vnd) as refund_amount_vnd
    from {{ ref('silver_returns') }}
    where status = 'refunded' and deleted_at is null
    group by order_item_id
)
select
    i.order_item_id, i.order_id, i.product_id,
    p.category, o.order_created_date,
    cast(i.quantity as bigint) as sold_quantity,
    coalesce(r.returned_quantity, cast(0 as bigint)) as returned_quantity,
    i.line_amount_vnd as gross_sales_vnd,
    coalesce(r.refund_amount_vnd, cast(0 as bigint)) as refund_amount_vnd,
    i.line_amount_vnd - coalesce(r.refund_amount_vnd, cast(0 as bigint)) as net_sales_vnd
from {{ ref('silver_order_items') }} i
join {{ ref('silver_orders') }} o on o.order_id = i.order_id
join {{ ref('silver_products') }} p on p.product_id = i.product_id
left join refunded_per_line r on r.order_item_id = i.order_item_id
where i.deleted_at is null
  and o.deleted_at is null
  and p.deleted_at is null
  and o.status = 'completed'
