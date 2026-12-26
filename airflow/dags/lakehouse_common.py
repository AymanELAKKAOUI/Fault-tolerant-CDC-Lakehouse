"""Helpers shared by the three DAGs (Airflow puts the dags folder on sys.path)."""
from __future__ import annotations

import os

DBT_BIN = os.environ.get("DBT_BIN", "dbt")
DBT_DIR = "/opt/airflow/dbt/lakehouse"
# The project folder is a bind mount from Windows: keep dbt's own output in /tmp.
DBT_FLAGS = "--profiles-dir . --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
# Iceberg commits are optimistic: a dbt merge and a maintenance rewrite of the same table at the same
# time make one of them fail with ICEBERG_COMMIT_ERROR. Every task that writes lakehouse tables takes the
# single slot of this pool, so builds and maintenance take turns (created by airflow-init).
WRITE_POOL = "lakehouse_writes"


def dbt(command: str) -> str:
    """Shell command that runs one dbt command in the project."""
    return f"cd {DBT_DIR} && {DBT_BIN} {command} {DBT_FLAGS}"


def trino_query(sql: str) -> list[tuple]:
    """Runs one statement on Trino and returns all rows (fetching drives the statement to completion)."""
    import trino

    conn = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino-coordinator"),
                               port=int(os.environ.get("TRINO_PORT", "8080")),
                               user="airflow", catalog="lakehouse")
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()
