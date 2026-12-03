{% macro payload_value(name, sql_type='varchar') -%}
cast(json_extract_scalar(payload_json, '$.{{ name }}') as {{ sql_type }})
{%- endmacro %}

{% macro payload_timestamp(name) -%}
cast(from_iso8601_timestamp_nanos(json_extract_scalar(payload_json, '$.{{ name }}')) as timestamp(6) with time zone)
{%- endmacro %}

{% macro event_metadata() -%}
source_version,
event_id as source_event_id,
source_system,
ingested_at,
{{ payload_timestamp('created_at') }} as created_at,
{{ payload_timestamp('updated_at') }} as updated_at,
{{ payload_timestamp('deleted_at') }} as deleted_at
{%- endmacro %}
