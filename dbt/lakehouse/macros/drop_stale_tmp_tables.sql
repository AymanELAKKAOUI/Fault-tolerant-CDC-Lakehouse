{#
  Runs at the start of every dbt invocation (on-run-start in dbt_project.yml).
  A dbt run that is killed half-way (worker restart, Airflow retry, laptop sleep) can leave its
  "<model>__dbt_tmp" table behind in Iceberg, and the next run then fails with TABLE_ALREADY_EXISTS.
  Airflow runs at most one medallion_build at a time (max_active_runs=1), so any temp table that
  exists when a run starts belongs to a dead run and is safe to drop.
#}
{% macro drop_stale_tmp_tables() %}
  {% if execute %}
    {% set q %}
      select table_schema, table_name
      from {{ target.database }}.information_schema.tables
      where table_schema in ('silver', 'gold')
        and table_type = 'BASE TABLE'
        and table_name like '%\_\_dbt\_tmp' escape '\'
    {% endset %}
    {% for row in run_query(q).rows %}
      {% do log("dropping leftover " ~ row[0] ~ "." ~ row[1], info=true) %}
      {% do run_query("drop table if exists " ~ target.database ~ "." ~ row[0] ~ "." ~ row[1]) %}
    {% endfor %}
  {% endif %}
{% endmacro %}
