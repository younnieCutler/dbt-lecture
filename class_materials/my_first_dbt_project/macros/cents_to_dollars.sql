
{% macro cents_to_dollars(column_name, scale=2) %}
    ({{ column_name }} / 100)::numeric(16, {{ scale }})
{% endmacro %}



generic
    ->

columns:
    - name: id
      description: "The unique identifier for the record"
      data_tests:
        - not_null:
            config:
        - unique
singular