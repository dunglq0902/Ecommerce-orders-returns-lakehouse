from airflow import DAG

from shoplake_worker import CYCLE, RUN_KEY, dag_options, worker


with DAG(
    dag_id="shoplake_bootstrap",
    schedule=None,
    **dag_options("bootstrap"),
) as bootstrap:
    migrate = worker("migrate", ["migrate"])
    register = worker("register_snapshot", [
        "init-dataset", "--dataset", "{{ params.dataset }}",
        "--snapshot-id", "{{ params.snapshot_id }}",
        "--high-watermark", "{{ params.high_watermark }}",
        "--snapshot-rows", "{{ params.snapshot_rows }}",
    ])
    migrate >> register >> worker("cycle", [*CYCLE, "--run-key", RUN_KEY])
