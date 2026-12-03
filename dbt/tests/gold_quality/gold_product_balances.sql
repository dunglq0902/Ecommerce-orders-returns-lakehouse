select *
from {{ ref('gold_product_sales') }}
where net_sales_vnd is distinct from gross_sales_vnd - refund_amount_vnd
   or gross_sales_vnd < 0 or refund_amount_vnd < 0 or net_sales_vnd < 0
   or sold_quantity <= 0 or returned_quantity < 0 or returned_quantity > sold_quantity
   or completed_order_count <= 0
   or returned_order_count < 0 or returned_order_count > completed_order_count
   or returned_order_rate is null
   or abs(returned_order_rate - cast(returned_order_count as double) / completed_order_count) >= 0.000000001
