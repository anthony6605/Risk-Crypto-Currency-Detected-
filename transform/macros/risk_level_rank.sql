{# LOW=1 ... EXTREME=4, so risk levels can be compared and ordered #}
{% macro risk_level_rank(column) -%}
    case {{ column }}
        when 'LOW' then 1
        when 'MEDIUM' then 2
        when 'HIGH' then 3
        when 'EXTREME' then 4
    end
{%- endmacro %}
