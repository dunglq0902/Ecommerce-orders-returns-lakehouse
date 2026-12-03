{% macro generate_schema_name(custom_schema_name, node) -%}
    {% set prefix = var('schema_prefix', target.schema) | trim %}
    {% if not modules.re.fullmatch('[a-z][a-z0-9_]{0,62}', prefix) %}
        {{ exceptions.raise_compiler_error('schema_prefix must be a lowercase SQL identifier') }}
    {% endif %}
    {{ prefix }}{% if custom_schema_name %}_{{ custom_schema_name | trim }}{% endif %}
{%- endmacro %}
