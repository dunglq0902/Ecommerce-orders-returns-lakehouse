{{ config(unique_key='product_id') }}
{{ latest_entity('stg_products', 'product_id', [
    'product_id', 'product_name', 'category', 'list_price_vnd',
    'source_version', 'source_event_id', 'source_system', 'ingested_at',
    'created_at', 'updated_at', 'deleted_at'
]) }}
