{% test null_percent_below(model, column_name, max_percent) %}

select
    100.00 * count(*) filter (where {{ column_name }} is null) / nullif(count(*), 0) as null_percent
from {{ model }}
having 100.00 * count(*) filter (where {{ column_name }} is null) / nullif(count(*), 0) > {{ max_percent }}

{% endtest %}
