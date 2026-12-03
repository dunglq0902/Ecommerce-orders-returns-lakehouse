from airflow import DAG
from shoplake_factory import build_dag

dag: DAG = build_dag(replay=False)
