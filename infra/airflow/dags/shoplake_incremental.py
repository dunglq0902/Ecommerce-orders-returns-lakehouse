from airflow import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from shoplake_worker import CYCLE, RUN_KEY, dag_options, worker


with DAG(
    dag_id="shoplake_incremental",
    schedule=CronDataIntervalTimetable("*/5 * * * *", timezone="UTC"),
    **dag_options("incremental"),
) as incremental:
    worker("cycle", [*CYCLE, "--run-key", RUN_KEY])
