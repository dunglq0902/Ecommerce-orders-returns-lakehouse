select
    order_created_date, product_id, category,
    count(distinct order_id) as completed_order_count,
    count(distinct case when returned_quantity > 0 then order_id end) as returned_order_count,
    sum(sold_quantity) as sold_quantity,
    sum(returned_quantity) as returned_quantity,
    sum(gross_sales_vnd) as gross_sales_vnd,
    sum(refund_amount_vnd) as refund_amount_vnd,
    sum(net_sales_vnd) as net_sales_vnd,
    cast(count(distinct case when returned_quantity > 0 then order_id end) as double)
        / nullif(count(distinct order_id), 0) as returned_order_rate,
    {{ gold_audit() }}
from {{ ref('int_order_line_finance') }}
group by order_created_date, product_id, category
