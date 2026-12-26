"""Bronze -> Silver -> Gold with dbt on Trino, every 15 minutes.

One run at a time (max_active_runs=1): two concurrent merges into the same Iceberg table would
conflict, because Iceberg commits are optimistic (experiment E10). dbt build runs the models and
their tests (data tests and unit tests) together.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from lakehouse_common import WRITE_POOL, dbt


@dag(
    dag_id="medallion_build",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["transformation", "dbt"],
)
def medallion_build():
    freshness = BashOperator(task_id="source_freshness", bash_command=dbt("source freshness"), retries=0)
    silver = BashOperator(task_id="build_silver", bash_command=dbt("build --select silver"),
                          pool=WRITE_POOL, trigger_rule="all_done")   # build even when the source is idle (freshness warns)
    gold = BashOperator(task_id="build_gold", bash_command=dbt("build --select gold analytics"),
                        pool=WRITE_POOL)
    freshness >> silver >> gold


medallion_build()
