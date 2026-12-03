with expected as (
    select o.order_created_date,
        count(distinct o.order_id) as created_count,
        count(distinct case when o.status = 'completed' then o.order_id end) as completed_count,
        count(distinct case when o.status = 'cancelled' then o.order_id end) as cancelled_count,
        count(distinct case when r.return_id is not null then o.order_id end) as returned_count
    from {{ ref('silver_orders') }} o
    left join {{ ref('silver_returns') }} r
        on r.order_id = o.order_id and r.status = 'refunded' and r.deleted_at is null
    where o.deleted_at is null
    group by o.order_created_date
)
select coalesce(d.order_created_date, e.order_created_date) as order_created_date
from {{ ref('gold_daily_sales') }} d
full outer join expected e on d.order_created_date = e.order_created_date
where d.created_order_count is distinct from e.created_count
   or d.completed_order_count is distinct from e.completed_count
   or d.cancelled_order_count is distinct from e.cancelled_count
   or d.returned_order_count is distinct from e.returned_count
