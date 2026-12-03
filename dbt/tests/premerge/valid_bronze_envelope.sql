select batch_id, source_row, event_id
from {{ source('bronze', 'events') }}
where event_id is null or entity_id is null or payload_hash is null
   or source_version is null or source_version <= 0
   or schema_version is null or schema_version <> 1
   or entity_type is null or entity_type not in ('product', 'order', 'order_item', 'return')
   or source_system is distinct from 'synthetic_shop'
   or occurred_at is null or received_at is null or ingested_at is null
   or batch_id is null or source_row is null or source_row <= 0
   or source_uri is null or batch_checksum is null
   or entity_id is distinct from case entity_type
       when 'product' then json_extract_scalar(payload_json, '$.product_id')
       when 'order' then json_extract_scalar(payload_json, '$.order_id')
       when 'order_item' then json_extract_scalar(payload_json, '$.order_item_id')
       when 'return' then json_extract_scalar(payload_json, '$.return_id')
   end
