with order_counts as (
    select order_created_date,
        count(distinct order_id) as created_order_count,
        count(distinct case when status = 'completed' then order_id end) as completed_order_count,
        count(distinct case when status = 'cancelled' then order_id end) as cancelled_order_count
    from {{ ref('silver_orders') }}
    where deleted_at is null
    group by order_created_date
),
finance as (
    select order_created_date,
        count(distinct case when returned_quantity > 0 then order_id end) as returned_order_count,
        sum(gross_sales_vnd) as gross_sales_vnd,
        sum(refund_amount_vnd) as refund_amount_vnd,
        sum(net_sales_vnd) as net_sales_vnd
    from {{ ref('int_order_line_finance') }}
    group by order_created_date
)
select
    o.order_created_date,
    o.created_order_count, o.completed_order_count, o.cancelled_order_count,
    coalesce(f.returned_order_count, cast(0 as bigint)) as returned_order_count,
    coalesce(f.gross_sales_vnd, cast(0 as bigint)) as gross_sales_vnd,
    coalesce(f.refund_amount_vnd, cast(0 as bigint)) as refund_amount_vnd,
    coalesce(f.net_sales_vnd, cast(0 as bigint)) as net_sales_vnd,
    cast(o.cancelled_order_count as double) / nullif(o.created_order_count, 0) as cancelled_order_rate,
    cast(coalesce(f.returned_order_count, 0) as double) / nullif(o.completed_order_count, 0) as returned_order_rate,
    {{ gold_audit() }}
from order_counts o
left join finance f on f.order_created_date = o.order_created_date
