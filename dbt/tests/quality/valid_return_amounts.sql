select r.return_id, r.order_item_id, r.return_quantity, r.refund_amount_vnd
from {{ ref('silver_returns') }} r
left join {{ ref('silver_order_items') }} i on i.order_item_id = r.order_item_id
where r.return_quantity is null or r.return_quantity <= 0
   or r.refund_amount_vnd is null or r.refund_amount_vnd <= 0
   or (r.deleted_at is null
       and r.refund_amount_vnd <> cast(r.return_quantity as bigint) * i.unit_price_vnd)
