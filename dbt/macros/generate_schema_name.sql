-- By default dbt names custom schemas "<target schema>_<custom schema>" (e.g. dbt_dbt_gold).
-- Use the custom schema name as-is so models land in dbt_staging / dbt_gold exactly.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
