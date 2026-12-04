FROM apache/airflow:2.11.2-python3.12@sha256:6e9b7079f0b2d9d4a3f08f0dcd418d9ec2eb1abcf429089f78f7874f558d1eeb
RUN pip install --no-cache-dir \
    "apache-airflow==2.11.2" \
    "apache-airflow-providers-cncf-kubernetes==10.13.0" \
    "apache-airflow-providers-amazon==9.22.0" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.2/constraints-3.12.txt" \
    && pip check
COPY --chown=airflow:root infra/airflow/v2/dags.py /opt/airflow/dags/shoplake_v2_dags.py
