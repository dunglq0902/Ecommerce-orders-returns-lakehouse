select
    e.batch_id, e.source_row, e.source_uri,
    e.event_id, e.entity_type, e.entity_id,
    e.source_version, e.schema_version,
    e.payload_json, e.payload_hash,
    e.occurred_at, e.received_at, e.ingested_at,
    e.source_system, e.batch_checksum
from {{ source('bronze', 'events') }} e
join {{ ref('stg_event_keys') }} k
  on e.event_id = k.event_id
 and e.batch_id = k.batch_id
 and e.source_row = k.source_row
