{#- Median of a sorted, non-empty array: the middle value, or the average of the
    two middle values. Used because Databricks SQL doesn't allow median() with a
    sliding window frame. -#}
{% macro array_median(sorted_array) -%}
    case when size({{ sorted_array }}) > 0 then
        (
            element_at({{ sorted_array }}, cast(floor((size({{ sorted_array }}) + 1) / 2) as int))
            + element_at({{ sorted_array }}, cast(ceil((size({{ sorted_array }}) + 1) / 2) as int))
        ) / 2
    end
{%- endmacro %}
