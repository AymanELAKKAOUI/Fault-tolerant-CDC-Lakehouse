"""Daily Iceberg table maintenance through Trino.

For every table in bronze, silver and gold:
  * optimize: rewrites small data files into larger ones (the sink commits every minute, so Bronze
    collects many small files; experiment E12)
  * expire_snapshots: drops snapshots older than the retention, so time travel only reaches that far
  * remove_orphan_files: deletes files that no snapshot references (e.g. left by failed commits)
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

from lakehouse_common import WRITE_POOL, trino_query

RETENTION = "7d"


@dag(
    dag_id="lakehouse_maintenance",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["maintenance"],
)
def lakehouse_maintenance():
    @task(pool=WRITE_POOL)   # never at the same time as a dbt build (lakehouse_common.WRITE_POOL)
    def maintain(schema: str) -> list[str]:
        tables = [r[0] for r in trino_query(
            f"select table_name from lakehouse.information_schema.tables "
            f"where table_schema = '{schema}' and table_type = 'BASE TABLE'")]
        for t in tables:
            name = f'lakehouse.{schema}."{t}"'
            before = trino_query(f'select count(*) from lakehouse.{schema}."{t}$files"')[0][0]
            trino_query(f"alter table {name} execute optimize(file_size_threshold => '64MB')")
            trino_query(f"alter table {name} execute expire_snapshots(retention_threshold => '{RETENTION}')")
            trino_query(f"alter table {name} execute remove_orphan_files(retention_threshold => '{RETENTION}')")
            after = trino_query(f'select count(*) from lakehouse.{schema}."{t}$files"')[0][0]
            print(f"{name}: {before} data files -> {after}")
        return tables

    maintain.expand(schema=["bronze", "silver", "gold"])


lakehouse_maintenance()
