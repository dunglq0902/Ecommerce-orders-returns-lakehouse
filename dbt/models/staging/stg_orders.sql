select
    {{ payload_value('order_id') }} as order_id,
    {{ payload_value('status') }} as status,
    {{ payload_timestamp('completed_at') }} as completed_at,
    cast(at_timezone({{ payload_timestamp('created_at') }}, 'Asia/Bangkok') as date) as order_created_date,
    {{ event_metadata() }}
from {{ ref('stg_events') }}
where entity_type = 'order'
