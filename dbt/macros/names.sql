{% macro validate_schema_prefix(value) -%}
    {% if not modules.re.fullmatch('(?:[a-z][a-z0-9_]{0,39}|v2_[a-z0-9][a-z0-9_]{0,39})', value | string) %}
        {{ exceptions.raise_compiler_error('ShopLake requires a schema prefix matching (?:[a-z][a-z0-9_]{0,39}|v2_[a-z0-9][a-z0-9_]{0,39})') }}
    {% endif %}
    {{ return(value) }}
{%- endmacro %}

{% macro quote_identifier(value) -%}
    {% if not modules.re.fullmatch('[a-z][a-z0-9_]{0,62}', value | string) %}
        {{ exceptions.raise_compiler_error('Invalid identifier') }}
    {% endif %}
    {{ return(adapter.quote(value)) }}
{%- endmacro %}

{% macro dataset_literal(value) -%}
    {% if not modules.re.fullmatch('[a-z0-9][a-z0-9_-]{0,62}', value | string) %}
        {{ exceptions.raise_compiler_error('Invalid dataset ID') }}
    {% endif %}
    {{ return("'" ~ value ~ "'") }}
{%- endmacro %}

{% macro transform_table(schema_prefix, name) -%}
    {{ quote_identifier(target.database) }}.{{ quote_identifier(validate_schema_prefix(schema_prefix) ~ '_transform') }}.{{ quote_identifier(name) }}
{%- endmacro %}

{% macro bronze_table(schema_prefix) -%}
    {{ quote_identifier(target.database) }}.{{ quote_identifier(validate_schema_prefix(schema_prefix) ~ '_bronze') }}.{{ quote_identifier('events') }}
{%- endmacro %}

{% macro run_table(schema_prefix, run_key, part) -%}
    {% if not modules.re.fullmatch('[a-z][a-z0-9_]{0,31}', run_key | string) %}
        {{ exceptions.raise_compiler_error('Invalid run key') }}
    {% endif %}
    {{ transform_table(schema_prefix, 'run_' ~ run_key ~ '_' ~ part) }}
{%- endmacro %}
