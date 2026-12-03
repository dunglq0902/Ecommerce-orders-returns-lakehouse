select o.order_id
from {{ ref('silver_orders') }} o
left join {{ ref('silver_order_items') }} i
    on i.order_id = o.order_id and i.deleted_at is null
where o.deleted_at is null
group by o.order_id
having count(i.order_item_id) = 0
