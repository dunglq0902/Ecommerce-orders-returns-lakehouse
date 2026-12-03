{{ config(unique_key='return_id') }}
{{ latest_entity('stg_returns', 'return_id', [
    'return_id', 'order_id', 'order_item_id', 'status',
    'return_quantity', 'refund_amount_vnd', 'returned_at',
    'source_version', 'source_event_id', 'source_system', 'ingested_at',
    'created_at', 'updated_at', 'deleted_at'
]) }}
