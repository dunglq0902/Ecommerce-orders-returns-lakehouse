select order_id, status, created_at, completed_at, order_created_date
from {{ ref('silver_orders') }}
where status is null or status not in ('pending', 'completed', 'cancelled')
   or (status = 'completed' and (
       completed_at is null or completed_at < created_at or completed_at > updated_at))
   or (status <> 'completed' and completed_at is not null)
   or order_created_date is distinct from cast(at_timezone(created_at, 'Asia/Bangkok') as date)
