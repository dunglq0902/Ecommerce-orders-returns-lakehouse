from airflow import DAG

from shoplake_worker import CYCLE, dag_options, worker


with DAG(
    dag_id="shoplake_replay",
    schedule=None,
    **dag_options("replay"),
) as replay:
    worker("cycle", [*CYCLE, "--run-key", "{{ params.run_key }}"])
