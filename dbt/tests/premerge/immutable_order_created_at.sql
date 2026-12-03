select order_id, count(distinct created_at) as different_created_at
from {{ ref('stg_orders') }}
group by order_id
having count(distinct created_at) <> 1 or count_if(created_at is null) > 0
