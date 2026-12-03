{% macro gold_audit() %}
{% set run_id = var('pipeline_run_id', env_var('RUN_ID', '')) %}
{% set started_at = var('pipeline_started_at', env_var('PIPELINE_STARTED_AT', '')) %}
{% if execute and (not run_id or not started_at) %}
    {{ exceptions.raise_compiler_error('Gold requires pipeline_run_id and pipeline_started_at from the owning ops.pipeline_runs row') }}
{% endif %}
'{{ run_id | replace("'", "''") }}' as pipeline_run_id,
cast(from_iso8601_timestamp_nanos('{{ (started_at or "1970-01-01T00:00:00Z") | replace("'", "''") }}') as timestamp(6) with time zone) as created_at,
cast(from_iso8601_timestamp_nanos('{{ (started_at or "1970-01-01T00:00:00Z") | replace("'", "''") }}') as timestamp(6) with time zone) as updated_at,
'synthetic_shop' as source_system,
cast(null as timestamp(6) with time zone) as deleted_at,
cast(1.0 as double) as dq_score
{% endmacro %}
