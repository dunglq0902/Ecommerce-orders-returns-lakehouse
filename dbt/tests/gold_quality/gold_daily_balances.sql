select *
from {{ ref('gold_daily_sales') }}
where net_sales_vnd is distinct from gross_sales_vnd - refund_amount_vnd
   or gross_sales_vnd < 0 or refund_amount_vnd < 0 or net_sales_vnd < 0
   or created_order_count <= 0
   or completed_order_count < 0 or cancelled_order_count < 0 or returned_order_count < 0
   or completed_order_count + cancelled_order_count > created_order_count
   or returned_order_count > completed_order_count
   or (created_order_count = 0 and cancelled_order_rate is not null)
   or (created_order_count > 0 and (
       cancelled_order_rate is null or
       abs(cancelled_order_rate - cast(cancelled_order_count as double) / created_order_count) >= 0.000000001))
   or (completed_order_count = 0 and returned_order_rate is not null)
   or (completed_order_count > 0 and (
       returned_order_rate is null or
       abs(returned_order_rate - cast(returned_order_count as double) / completed_order_count) >= 0.000000001))
