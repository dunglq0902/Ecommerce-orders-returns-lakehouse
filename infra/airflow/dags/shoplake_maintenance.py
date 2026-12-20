from airflow import DAG

from shoplake_worker import dag_options, worker


with DAG(
    dag_id="shoplake_maintenance",
    schedule=None,
    **dag_options("maintenance"),
) as maintenance:
    worker("check_health", ["maintenance", "--dataset", "{{ params.dataset }}"])
