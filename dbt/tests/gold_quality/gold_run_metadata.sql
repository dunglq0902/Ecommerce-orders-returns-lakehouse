{% set run_id = var('pipeline_run_id', env_var('RUN_ID', '')) %}
{% set started_at = var('pipeline_started_at', env_var('PIPELINE_STARTED_AT', '')) %}
{% if execute and (not run_id or not started_at) %}
    {{ exceptions.raise_compiler_error('Gold quality requires pipeline_run_id and pipeline_started_at') }}
{% endif %}
{% for model in ['gold_daily_sales', 'gold_product_sales'] %}
select '{{ model }}' as model_name, order_created_date
from {{ ref(model) }}
where pipeline_run_id is distinct from '{{ run_id | replace("'", "''") }}'
   or created_at is distinct from cast(from_iso8601_timestamp_nanos('{{ (started_at or "1970-01-01T00:00:00Z") | replace("'", "''") }}') as timestamp(6) with time zone)
   or updated_at is distinct from created_at
   or source_system is distinct from 'synthetic_shop'
   or deleted_at is not null
   or dq_score is distinct from cast(1.0 as double)
{% if not loop.last %}union all{% endif %}
{% endfor %}
