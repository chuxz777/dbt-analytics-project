{% test date_in_range(model, column_name, min_date=None, max_date=None) %}

select *
from {{ model }}
where true
  {% if min_date is not none %}
    and {{ column_name }} < '{{ min_date }}'
  {% endif %}
  {% if max_date is not none %}
    and {{ column_name }} > '{{ max_date }}'
  {% endif %}

{% endtest %}
