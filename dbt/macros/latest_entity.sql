{% macro latest_entity(staging_model, key, columns) %}
with ranked as (
    select *,
        row_number() over (
            partition by {{ key }}
            order by source_version desc, source_event_id asc
        ) as version_rank
    from {{ ref(staging_model) }}
),
latest as (
    select {{ columns | join(', ') }}
    from ranked
    where version_rank = 1
)
select latest.*
from latest
{% if is_incremental() %}
-- Filter the MERGE input, not the MERGE ON clause. A version predicate in ON
-- would turn stale matched entities into unmatched inserts and duplicate keys.
where not exists (
    select 1 from {{ this }} as current_state
    where current_state.{{ key }} = latest.{{ key }}
      and current_state.source_version >= latest.source_version
)
{% endif %}
{% endmacro %}
