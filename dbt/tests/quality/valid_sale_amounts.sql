select order_item_id, quantity, unit_price_vnd, line_amount_vnd
from {{ ref('silver_order_items') }}
where quantity is null or quantity <= 0
   or unit_price_vnd is null or unit_price_vnd <= 0
   or line_amount_vnd is null
   or line_amount_vnd <> cast(quantity as bigint) * unit_price_vnd
