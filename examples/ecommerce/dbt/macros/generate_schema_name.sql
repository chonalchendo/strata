-- Override the default schema name generation.
-- When a custom schema is provided (e.g., +schema: staging or +schema: gold),
-- use it directly instead of prefixing with the default schema.
-- This ensures models land in the exact schema specified in dbt_project.yml.

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
