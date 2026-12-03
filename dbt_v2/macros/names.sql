{% macro v2_schema_prefix(value) -%}
    {% if not modules.re.fullmatch('v2_[a-z0-9][a-z0-9_]{0,39}', value | string) %}
        {{ exceptions.raise_compiler_error('V2 requires a schema prefix matching v2_[a-z0-9][a-z0-9_]{0,39}') }}
    {% endif %}
    {{ return(value) }}
{%- endmacro %}

{% macro v2_identifier(value) -%}
    {% if not modules.re.fullmatch('[a-z][a-z0-9_]{0,62}', value | string) %}
        {{ exceptions.raise_compiler_error('Invalid V2 identifier') }}
    {% endif %}
    {{ return(adapter.quote(value)) }}
{%- endmacro %}

{% macro v2_dataset(value) -%}
    {% if not modules.re.fullmatch('[a-z0-9][a-z0-9_-]{0,62}', value | string) %}
        {{ exceptions.raise_compiler_error('Invalid V2 dataset ID') }}
    {% endif %}
    {{ return("'" ~ value ~ "'") }}
{%- endmacro %}

{% macro v2_table(schema_prefix, name) -%}
    {{ v2_identifier(target.database) }}.{{ v2_identifier(v2_schema_prefix(schema_prefix) ~ '_transform') }}.{{ v2_identifier(name) }}
{%- endmacro %}

{% macro v2_bronze(schema_prefix) -%}
    {{ v2_identifier(target.database) }}.{{ v2_identifier(v2_schema_prefix(schema_prefix) ~ '_bronze') }}.{{ v2_identifier('events') }}
{%- endmacro %}

{% macro v2_run_table(schema_prefix, run_key, part) -%}
    {% if not modules.re.fullmatch('[a-z][a-z0-9_]{0,31}', run_key | string) %}
        {{ exceptions.raise_compiler_error('Invalid V2 run key') }}
    {% endif %}
    {{ v2_table(schema_prefix, 'run_' ~ run_key ~ '_' ~ part) }}
{%- endmacro %}
