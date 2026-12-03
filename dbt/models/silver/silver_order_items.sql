{{ config(unique_key='order_item_id') }}
{{ latest_entity('stg_order_items', 'order_item_id', [
    'order_item_id', 'order_id', 'product_id',
    'quantity', 'unit_price_vnd', 'line_amount_vnd',
    'source_version', 'source_event_id', 'source_system', 'ingested_at',
    'created_at', 'updated_at', 'deleted_at'
]) }}
