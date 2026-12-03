-- Read Bronze before stg_events removes repeated deliveries.
select event_id, count(distinct payload_hash) as different_payloads
from {{ source('bronze', 'events') }}
group by event_id
having count(distinct payload_hash) > 1
