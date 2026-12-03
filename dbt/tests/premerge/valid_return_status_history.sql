with history as (
    select return_id, source_version, status,
        lag(status) over (
            partition by return_id order by source_version, source_event_id
        ) as previous_status
    from {{ ref('stg_returns') }}
)
select *
from history
where status is null or status not in ('requested', 'refunded', 'rejected')
   or (previous_status in ('refunded', 'rejected') and status <> previous_status)
