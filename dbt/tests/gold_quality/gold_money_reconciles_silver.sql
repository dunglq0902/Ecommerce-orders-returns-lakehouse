-- Independent aggregation from Silver, without int_order_line_finance.
with gross as (
    select o.order_created_date, sum(i.line_amount_vnd) as gross_sales_vnd
    from {{ ref('silver_orders') }} o
    join {{ ref('silver_order_items') }} i on i.order_id = o.order_id
    where o.status = 'completed' and o.deleted_at is null and i.deleted_at is null
    group by o.order_created_date
),
refund as (
    select o.order_created_date, sum(r.refund_amount_vnd) as refund_amount_vnd
    from {{ ref('silver_returns') }} r
    join {{ ref('silver_orders') }} o on o.order_id = r.order_id
    where r.status = 'refunded' and r.deleted_at is null
      and o.status = 'completed' and o.deleted_at is null
    group by o.order_created_date
),
expected as (
    select coalesce(g.order_created_date, r.order_created_date) as order_created_date,
        coalesce(g.gross_sales_vnd, cast(0 as bigint)) as gross_sales_vnd,
        coalesce(r.refund_amount_vnd, cast(0 as bigint)) as refund_amount_vnd
    from gross g
    full outer join refund r on r.order_created_date = g.order_created_date
)
select coalesce(d.order_created_date, e.order_created_date) as order_created_date
from {{ ref('gold_daily_sales') }} d
full outer join expected e on e.order_created_date = d.order_created_date
where d.order_created_date is null
   or d.gross_sales_vnd is distinct from coalesce(e.gross_sales_vnd, cast(0 as bigint))
   or d.refund_amount_vnd is distinct from coalesce(e.refund_amount_vnd, cast(0 as bigint))
