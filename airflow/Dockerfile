# Airflow + dbt-trino. dbt lives in its own virtualenv so its dependencies cannot clash with Airflow's.
ARG AIRFLOW_BASE_IMAGE=apache/airflow:3.4.0
FROM ${AIRFLOW_BASE_IMAGE}
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-trino \
 && /home/airflow/dbt-venv/bin/dbt --version
RUN pip install --no-cache-dir trino pytest
ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt
