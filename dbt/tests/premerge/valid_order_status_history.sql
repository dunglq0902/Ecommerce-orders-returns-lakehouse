with history as (
    select order_id, source_version, status,
        lag(status) over (
            partition by order_id order by source_version, source_event_id
        ) as previous_status
    from {{ ref('stg_orders') }}
)
select *
from history
where status is null or status not in ('pending', 'completed', 'cancelled')
   or (previous_status in ('completed', 'cancelled') and status <> previous_status)
