{% macro save_before(relation) %}

{% set tmp_table = "_dbt_stats_" ~ this.identifier %}

{% if execute %}
  {% set relation_exists_query %}
    select 1 from information_schema.tables 
    where table_schema = '{{ relation.schema }}' and table_name = '{{ relation.identifier }}' limit 1
  {% endset %}
  
  {% set relation_exists = run_query(relation_exists_query).columns[0].values() | length > 0 %}
{% else %}
  {% set relation_exists = false %}
{% endif %}

{% if relation_exists %}
create temporary table {{ tmp_table }} as
select
    '{{ relation.schema }}.{{ relation.identifier }}'  as table_name,
    count(*)          as count_before,
    current_timestamp as start_at
from {{ relation }};
{% else %}
create temporary table {{ tmp_table }} as
select
    '{{ relation.schema }}.{{ relation.identifier }}'  as table_name,
    0::int         as count_before,
    current_timestamp  as start_at;
{% endif %}

{% endmacro %}
