select order_item_id
from {{ ref('stg_order_items') }}
group by order_item_id
having count(distinct order_id) <> 1
    or count(distinct product_id) <> 1
    or count(distinct quantity) <> 1
    or count(distinct unit_price_vnd) <> 1
    or count(distinct line_amount_vnd) <> 1
    or count_if(
        order_id is null or product_id is null or quantity is null
        or unit_price_vnd is null or line_amount_vnd is null
    ) > 0
