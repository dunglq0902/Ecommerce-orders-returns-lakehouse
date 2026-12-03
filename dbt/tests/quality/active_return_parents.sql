select r.return_id, r.order_id, r.order_item_id
from {{ ref('silver_returns') }} r
left join {{ ref('silver_orders') }} o on o.order_id = r.order_id
left join {{ ref('silver_order_items') }} i on i.order_item_id = r.order_item_id
where r.deleted_at is null
  and (o.order_id is null or i.order_item_id is null
       or o.deleted_at is not null or i.deleted_at is not null
       or i.order_id is distinct from r.order_id
       or (r.status = 'refunded' and o.status <> 'completed'))
