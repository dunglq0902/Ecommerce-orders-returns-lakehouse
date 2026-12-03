select i.order_item_id, i.order_id, i.product_id
from {{ ref('silver_order_items') }} i
left join {{ ref('silver_orders') }} o on o.order_id = i.order_id
left join {{ ref('silver_products') }} p on p.product_id = i.product_id
where i.deleted_at is null
  and (o.order_id is null or p.product_id is null
       or o.deleted_at is not null or p.deleted_at is not null)
