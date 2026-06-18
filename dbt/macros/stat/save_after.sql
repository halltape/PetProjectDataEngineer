{% macro save_after(relation) %}

{% set tmp_table = "_dbt_stats_" ~ this.identifier %}

insert into airflow_monitoring.all_tables_update_log
select
    table_name,
    statement_timestamp(),
    count_before,
    (select count(*) from {{ relation }}),
    start_at
from {{ tmp_table }};

{% endmacro %}