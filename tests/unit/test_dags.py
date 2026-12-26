"""DAG integrity. Needs Airflow, so run it inside the scheduler container:
    docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests/test_dags.py
"""
import pytest

pytest.importorskip("airflow.models")   # skips on Windows; runs inside the Airflow container


def test_dags_import_without_errors():
    import sys
    from airflow.models import DagBag

    sys.path.insert(0, "/opt/airflow/dags")   # the DAG processor does this; lakehouse_common.py lives there
    bag = DagBag(dag_folder="/opt/airflow/dags")   # Airflow 3 dropped include_examples (examples are off in config)
    assert bag.import_errors == {}
    assert {"cdc_ingestion_guard", "medallion_build", "lakehouse_maintenance"} <= set(bag.dag_ids)
    assert bag.get_dag("medallion_build").max_active_runs == 1
    assert [t.task_id for t in bag.get_dag("medallion_build").topological_sort()] == \
        ["source_freshness", "build_silver", "build_gold"]
