{{ config(unique_key='order_id') }}
{{ latest_entity('stg_orders', 'order_id', [
    'order_id', 'status', 'completed_at', 'order_created_date',
    'source_version', 'source_event_id', 'source_system', 'ingested_at',
    'created_at', 'updated_at', 'deleted_at'
]) }}
