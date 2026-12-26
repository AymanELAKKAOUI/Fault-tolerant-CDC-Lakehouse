"""Supervises the ingestion pipeline (Postgres -> Debezium -> Kafka -> Iceberg sink -> Bronze).

Every 5 minutes:
  1. asks Kafka Connect (either worker) for the status of both connectors and restarts any failed
     connector or task;
  2. fails, so that it shows red and retries, if the newest Bronze snapshot is older than two
     commit intervals plus a minute. This check also fails while the generator is stopped, because
     no new events arrive: that is expected.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import requests
from airflow.sdk import dag, task

from lakehouse_common import trino_query

CONNECT_URLS = os.environ.get("CONNECT_URLS", "http://connect1:8083").split(",")
COMMIT_MS = int(os.environ.get("ICEBERG_COMMIT_INTERVAL_MS", "60000"))
EXPECTED = {"shop-cdc", "lakehouse-sink"}


@dag(
    dag_id="cdc_ingestion_guard",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["ingestion", "reliability"],
)
def cdc_ingestion_guard():
    @task
    def check_and_heal_connectors() -> dict:
        status, base, last_error = None, None, None
        for base in CONNECT_URLS:
            try:
                status = requests.get(f"{base}/connectors?expand=status", timeout=5).json()
                break
            except requests.RequestException as exc:
                last_error = exc
        if status is None:
            raise RuntimeError(f"no Kafka Connect worker answered: {last_error}")
        missing = EXPECTED - set(status)
        if missing:
            raise RuntimeError(f"connectors not registered: {sorted(missing)} (run connect/register.ps1)")
        report = {}
        for name, info in status.items():
            st = info["status"]
            if st["connector"]["state"] == "FAILED":
                print(f"restarting connector {name}")
                requests.post(f"{base}/connectors/{name}/restart?includeTasks=true&onlyFailed=true", timeout=10)
            for t in st["tasks"]:
                if t["state"] == "FAILED":
                    print(f"restarting {name} task {t['id']} on {t['worker_id']}: {t.get('trace', '')[:300]}")
                    requests.post(f"{base}/connectors/{name}/tasks/{t['id']}/restart", timeout=10)
            report[name] = {"connector": st["connector"]["state"],
                            "tasks": {t["id"]: f"{t['state']} on {t['worker_id']}" for t in st["tasks"]}}
        print(report)
        return report

    @task
    def check_bronze_freshness() -> float:
        last = trino_query('select max(committed_at) from lakehouse.bronze."page_views$snapshots"')[0][0]
        if last is None:
            raise RuntimeError("Bronze has no snapshot yet")
        age = (datetime.now(timezone.utc) - last).total_seconds()
        limit = 2 * COMMIT_MS / 1000 + 60
        print(f"newest Bronze snapshot: {last} ({age:.0f} s old, limit {limit:.0f} s)")
        if age > limit:
            raise RuntimeError(f"Bronze is stale: {age:.0f} s since the last commit")
        return age

    check_and_heal_connectors() >> check_bronze_freshness()


cdc_ingestion_guard()
