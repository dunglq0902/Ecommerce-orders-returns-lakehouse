{% macro v2_silver_bigint(value, name, minimum=0) -%}
    {% if not modules.re.fullmatch('[0-9]{1,19}', value | string)
          or (value | int) < minimum or (value | int) > 9223372036854775807 %}
        {{ exceptions.raise_compiler_error('Invalid V2 ' ~ name) }}
    {% endif %}
    {{ return(value | int) }}
{%- endmacro %}

{% macro v2_silver_schema(schema_prefix) -%}
    {{ v2_identifier(target.database) }}.{{ v2_identifier(v2_schema_prefix(schema_prefix) ~ '_transform') }}
{%- endmacro %}

{% macro v2_silver_assert_window(metadata, dataset, w_start=none, w_end=none, bronze_snapshot_id=none) %}
    {% set metadata_query %}
        select count(*) = 1 and count_if(dataset_id = {{ dataset }}
            {% if bronze_snapshot_id is not none %}
                and w_start is not distinct from {{ w_start if w_start is not none else 'cast(null as bigint)' }}
                and w_end = {{ w_end }} and bronze_snapshot_id = {{ bronze_snapshot_id }}
            {% endif %}
        ) = 1 from {{ metadata }}
    {% endset %}
    {% set result = run_query(metadata_query) %}
    {% if execute and not result.rows[0][0] %}
        {{ exceptions.raise_compiler_error('V2 run key belongs to a different dataset or frozen window') }}
    {% endif %}
{% endmacro %}

{% macro v2_prepare_silver(schema_prefix, run_key, dataset_id, w_start, w_end, bronze_snapshot_id) %}
    {% set dataset = v2_dataset(dataset_id) %}
    {% set end = v2_silver_bigint(w_end, 'end checkpoint') %}
    {% set start = v2_silver_bigint(w_start, 'start checkpoint') if w_start is not none else none %}
    {% set snapshot = v2_silver_bigint(bronze_snapshot_id, 'Bronze snapshot ID', 1) %}
    {% if start is not none and start >= end %}
        {{ exceptions.raise_compiler_error('V2 incremental window requires w_start < w_end') }}
    {% endif %}
    {% set bronze = v2_bronze(schema_prefix) %}
    {% set silver = v2_table(schema_prefix, 'silver_entities') %}
    {% set metadata = v2_run_table(schema_prefix, run_key, 'window') %}
    {% set delta = v2_run_table(schema_prefix, run_key, 'delta') %}

    {% do run_query('create schema if not exists ' ~ v2_silver_schema(schema_prefix)) %}
    {% set create_silver %}
        create table if not exists {{ silver }} (
            dataset_id varchar not null,
            entity_type varchar not null,
            entity_id varchar not null,
            source_version bigint not null,
            event_id varchar not null,
            payload_json varchar not null,
            payload_hash varchar not null,
            occurred_at timestamp(6) with time zone not null,
            operation varchar not null
        ) with (format = 'PARQUET', format_version = 2,
                partitioning = ARRAY['dataset_id', 'entity_type'])
    {% endset %}
    {% do run_query(create_silver) %}
    {% set freeze_window %}
        create table if not exists {{ metadata }} as
        select {{ dataset }} as dataset_id,
            cast({{ start if start is not none else 'null' }} as bigint) as w_start,
            cast({{ end }} as bigint) as w_end, cast({{ snapshot }} as bigint) as bronze_snapshot_id
    {% endset %}
    {% do run_query(freeze_window) %}
    {% do v2_silver_assert_window(metadata, dataset, start, end, snapshot) %}

    {% set select_delta %}
        create table if not exists {{ delta }} as
        select distinct dataset_id, entity_type, entity_id, source_version, event_id,
            payload_json, payload_hash, occurred_at, operation, source_position, snapshot_sequence
        from {{ bronze }} for version as of {{ snapshot }}
        where dataset_id = {{ dataset }} and schema_version = 2
        {% if start is none %}
            and record_type = 'SNAPSHOT'
        {% else %}
            and record_type = 'CDC' and source_position > {{ start }} and source_position <= {{ end }}
        {% endif %}
    {% endset %}
    {% do run_query(select_delta) %}
    {% do v2_silver_assert_coverage(metadata, delta) %}
{% endmacro %}

{% macro v2_silver_assert_coverage(metadata, delta) %}
    {% set verify_delta %}
        with coverage as (
            select count(*) as row_total,
                count(distinct snapshot_sequence) as snapshot_total,
                min(snapshot_sequence) as first_snapshot_sequence,
                max(snapshot_sequence) as last_snapshot_sequence,
                count(distinct source_position) as source_total,
                min(source_position) as first_source_position,
                max(source_position) as last_source_position
            from {{ delta }}
        )
        select row_total > 0 and case when w_start is null then
            row_total = snapshot_total and first_snapshot_sequence = 1
                and last_snapshot_sequence = row_total
        else
            row_total = source_total and row_total = w_end - w_start
                and first_source_position = w_start + 1 and last_source_position = w_end
        end
        from {{ metadata }} cross join coverage
    {% endset %}
    {% set result = run_query(verify_delta) %}
    {% if execute and not result.rows[0][0] %}
        {{ exceptions.raise_compiler_error('V2 pinned Bronze snapshot does not cover the frozen window') }}
    {% endif %}
{% endmacro %}

{% macro v2_silver_pending(delta, silver, dataset) %}
    select incoming.*
    from {{ delta }} incoming
    left join {{ silver }} current
      on current.dataset_id = incoming.dataset_id and current.entity_type = incoming.entity_type
        and current.entity_id = incoming.entity_id
    where incoming.dataset_id = {{ dataset }}
        and (current.entity_id is null or incoming.source_version > current.source_version)
{% endmacro %}

{% macro v2_silver_latest(pending) %}
    select dataset_id, entity_type, entity_id, source_version, event_id, payload_json, payload_hash, occurred_at, operation
    from (
        select pending.*, row_number() over (
            partition by dataset_id, entity_type, entity_id
            order by source_version desc, event_id
        ) as version_rank
        from {{ pending }} pending
    )
    where version_rank = 1
{% endmacro %}

{% macro v2_apply_silver(schema_prefix, run_key, dataset_id) %}
    {% set dataset = v2_dataset(dataset_id) %}
    {% set metadata = v2_run_table(schema_prefix, run_key, 'window') %}
    {% set delta = v2_run_table(schema_prefix, run_key, 'delta') %}
    {% set silver = v2_table(schema_prefix, 'silver_entities') %}
    {% do v2_silver_assert_window(metadata, dataset) %}
    {% do v2_silver_assert_coverage(metadata, delta) %}
    {% do v2_silver_check_versions(delta, silver, dataset) %}
    {% set updates = v2_run_table(schema_prefix, run_key, 'updates') %}
    {% set prepare_updates %}
        create table if not exists {{ updates }} as
        with pending as ({{ v2_silver_pending(delta, silver, dataset) }})
        {{ v2_silver_latest('pending') }}
    {% endset %}
    {% do run_query(prepare_updates) %}
    {% set affected = v2_run_table(schema_prefix, run_key, 'quality_orders') %}
    {% set scoped = v2_run_table(schema_prefix, run_key, 'quality_entities') %}
    {% do v2_silver_check_affected(updates, silver, dataset, affected, scoped) %}

    {% set merge_silver %}
        merge into {{ silver }} current
        using {{ updates }} incoming
        on current.dataset_id = incoming.dataset_id and current.entity_type = incoming.entity_type
            and current.entity_id = incoming.entity_id
        when matched and incoming.source_version > current.source_version then update set
            source_version = incoming.source_version, event_id = incoming.event_id,
            payload_json = incoming.payload_json, payload_hash = incoming.payload_hash,
            occurred_at = incoming.occurred_at, operation = incoming.operation
        when not matched then insert (
            dataset_id, entity_type, entity_id, source_version, event_id,
            payload_json, payload_hash, occurred_at, operation
        ) values (
            incoming.dataset_id, incoming.entity_type, incoming.entity_id, incoming.source_version,
            incoming.event_id, incoming.payload_json, incoming.payload_hash, incoming.occurred_at,
            incoming.operation
        )
    {% endset %}
    {% do run_query(merge_silver) %}
{% endmacro %}

{% macro v2_verify_silver(schema_prefix, run_key, dataset_id) %}
    {% set dataset = v2_dataset(dataset_id) %}
    {% set metadata = v2_run_table(schema_prefix, run_key, 'window') %}
    {% set delta = v2_run_table(schema_prefix, run_key, 'delta') %}
    {% set silver = v2_table(schema_prefix, 'silver_entities') %}
    {% do v2_silver_assert_window(metadata, dataset) %}
    {% set verify %}
        with accepted as (
            select * from {{ delta }} where dataset_id = {{ dataset }}
        ), expected as ({{ v2_silver_latest('accepted') }})
        select 'current entity missing, stale or divergent after merge'
        from expected
        left join {{ silver }} current using (dataset_id, entity_type, entity_id)
        where current.source_version is null or current.source_version < expected.source_version
            or (current.source_version = expected.source_version and
                row(current.event_id, current.payload_hash) is distinct from row(expected.event_id, expected.payload_hash))
        limit 1
    {% endset %}
    {% do v2_silver_fail_on_violation(verify) %}
{% endmacro %}
