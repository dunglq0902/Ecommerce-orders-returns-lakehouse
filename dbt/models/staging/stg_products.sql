select
    {{ payload_value('product_id') }} as product_id,
    {{ payload_value('product_name') }} as product_name,
    {{ payload_value('category') }} as category,
    {{ payload_value('list_price_vnd', 'bigint') }} as list_price_vnd,
    {{ event_metadata() }}
from {{ ref('stg_events') }}
where entity_type = 'product'
