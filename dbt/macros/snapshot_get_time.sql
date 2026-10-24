{% macro postgres__snapshot_get_time() -%}
    {%- set run_date = var('run_date', none) -%}
    {%- if run_date -%}
        '{{ run_date }}'::timestamp
    {%- else -%}
        {{ current_timestamp() }}::timestamp
    {%- endif -%}
{%- endmacro %}
