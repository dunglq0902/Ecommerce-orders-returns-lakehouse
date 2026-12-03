select
    {{ payload_value('return_id') }} as return_id,
    {{ payload_value('order_id') }} as order_id,
    {{ payload_value('order_item_id') }} as order_item_id,
    {{ payload_value('status') }} as status,
    {{ payload_value('return_quantity', 'integer') }} as return_quantity,
    {{ payload_value('refund_amount_vnd', 'bigint') }} as refund_amount_vnd,
    {{ payload_timestamp('returned_at') }} as returned_at,
    {{ event_metadata() }}
from {{ ref('stg_events') }}
where entity_type = 'return'
