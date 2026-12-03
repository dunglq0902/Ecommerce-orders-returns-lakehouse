select entity_type, entity_id, source_version,
    count(distinct payload_hash) as different_payloads
from {{ source('bronze', 'events') }}
group by entity_type, entity_id, source_version
having count(distinct payload_hash) > 1
