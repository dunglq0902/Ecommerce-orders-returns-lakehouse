with product as (
    select order_created_date,
        sum(gross_sales_vnd) as gross_sales_vnd,
        sum(refund_amount_vnd) as refund_amount_vnd,
        sum(net_sales_vnd) as net_sales_vnd
    from {{ ref('gold_product_sales') }}
    group by order_created_date
)
select coalesce(d.order_created_date, p.order_created_date) as order_created_date
from {{ ref('gold_daily_sales') }} d
full outer join product p on d.order_created_date = p.order_created_date
where d.order_created_date is null
   or d.gross_sales_vnd is distinct from coalesce(p.gross_sales_vnd, cast(0 as bigint))
   or d.refund_amount_vnd is distinct from coalesce(p.refund_amount_vnd, cast(0 as bigint))
   or d.net_sales_vnd is distinct from coalesce(p.net_sales_vnd, cast(0 as bigint))
