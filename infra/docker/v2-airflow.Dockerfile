ARG AIRFLOW_BASE=shoplake-airflow:2.11.2
FROM ${AIRFLOW_BASE}
COPY --chown=airflow:root infra/airflow/v2/dags.py /opt/airflow/dags/shoplake_v2_dags.py
