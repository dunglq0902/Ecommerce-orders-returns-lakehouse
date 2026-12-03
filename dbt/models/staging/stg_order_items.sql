select
    {{ payload_value('order_item_id') }} as order_item_id,
    {{ payload_value('order_id') }} as order_id,
    {{ payload_value('product_id') }} as product_id,
    {{ payload_value('quantity', 'integer') }} as quantity,
    {{ payload_value('unit_price_vnd', 'bigint') }} as unit_price_vnd,
    {{ payload_value('line_amount_vnd', 'bigint') }} as line_amount_vnd,
    {{ event_metadata() }}
from {{ ref('stg_events') }}
where entity_type = 'order_item'
