{#- Fails if the same combination of columns appears more than once
    (e.g. two rows for the same campaign on the same day). -#}
{% test unique_combination_of_columns(model, columns) %}

select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}
