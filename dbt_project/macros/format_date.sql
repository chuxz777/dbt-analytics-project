{% macro format_date(date_column) %}
    strftime({{ date_column }}, '%Y-%m-%d')
{% endmacro %}
