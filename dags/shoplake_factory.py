"""Airflow 2.11.2 DAG factory. Only metadata and references travel through Airflow."""

from datetime import timedelta
import hashlib
import os

import pendulum
from airflow.exceptions import AirflowException
from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

NAMESPACE = os.getenv("SHOPLAKE_NAMESPACE", "shoplake")
INGESTION_IMAGE = os.getenv("SHOPLAKE_INGESTION_IMAGE", "shoplake-ingestion:0.2.0")
DBT_IMAGE = os.getenv("SHOPLAKE_DBT_IMAGE", "shoplake-dbt:0.2.0")
RUN_ID = "airflow_{{ (dag.dag_id ~ '__' ~ run_id) | run_hash }}"
RUN_LABEL = "{{ (dag.dag_id ~ '__' ~ run_id) | run_hash }}"


def build_dag(*, replay: bool) -> DAG:
    name = "shoplake_replay" if replay else "shoplake_daily"
    with DAG(
        dag_id=name,
        schedule=None if replay else CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        catchup=False, max_active_runs=1, max_active_tasks=1,
        dagrun_timeout=timedelta(hours=6),
        default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
        params={
            "input": Param("s3://raw/incoming", type="string", pattern=r"^s3://[^/]+/.+"),
            **({"start_date": Param("2026-01-01", type="string", format="date"),
                "end_date": Param("2026-01-30", type="string", format="date"),
                "schema_prefix": Param("dev", type="string", pattern=r"^[a-z][a-z0-9_]*$",
                    description="Isolated destination namespace for this replay."),
                "fail_after_commit_once": Param(False, type="boolean",
                    description="Lab recovery check: interrupt the first ingest attempt after a new Bronze commit."),
                "fail_after_publish_once": Param(False, type="boolean",
                    description="Lab recovery check: interrupt the first publish attempt after latest is promoted.")}
               if replay else {}),
        },
        user_defined_filters={"run_hash": lambda value: hashlib.sha256(value.encode()).hexdigest()[:32]},
        tags=["shoplake", "received_at", "replay" if replay else "daily"],
    ) as dag:
        common = dict(
            namespace=NAMESPACE, in_cluster=True, service_account_name="shoplake-task",
            image_pull_policy="IfNotPresent", get_logs=True,
            do_xcom_push=False, on_finish_action="delete_pod",
            reattach_on_restart=True, startup_timeout_seconds=300,
            execution_timeout=timedelta(hours=3), pool="shoplake",
            env_from=[k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="shoplake-config")),
                      k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="shoplake-secrets"))],
            labels={"app": "shoplake-task", "shoplake-run": RUN_LABEL},
            env_vars=({"SCHEMA_PREFIX": "{{ params.schema_prefix }}",
                       "TRINO_SCHEMA": "{{ params.schema_prefix }}_bronze"} if replay else {}),
            container_resources=k8s.V1ResourceRequirements(
                requests={"cpu": "100m", "memory": "256Mi", "ephemeral-storage": "2Gi"},
                limits={"cpu": "2", "memory": os.getenv("SHOPLAKE_TASK_MEMORY", "1536Mi"), "ephemeral-storage": "12Gi"}),
            container_security_context={"runAsNonRoot": True, "runAsUser": 10001,
                "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
        )
        start = "{{ params.start_date }}" if replay else "{{ data_interval_start.in_timezone('UTC').strftime('%Y-%m-%d') }}"
        end = "{{ params.end_date }}" if replay else start
        ingest = KubernetesPodOperator(
            task_id="ingest", name="shoplake-ingest", image=INGESTION_IMAGE,
            cmds=["python", "/app/task_driver.py"],
            arguments=["--input", "{{ params.input }}", "--start-date", start,
                       "--end-date", end, "--run-id", RUN_ID] + (
                           ["--fail-at", "{{ 'after_commit' if params.fail_after_commit_once and ti.try_number == 1 else 'none' }}"]
                           if replay else []),
            skip_on_exit_code=99, **common)
        transform = KubernetesPodOperator(
            task_id="transform", name="shoplake-transform", image=DBT_IMAGE,
            cmds=["python", "-m", "shoplake"],
            arguments=["transform", "--run-id", RUN_ID], **common)
        publish = KubernetesPodOperator(
            task_id="publish", name="shoplake-publish", image=INGESTION_IMAGE,
            cmds=["python", "-m", "shoplake"],
            arguments=["publish", "--run-id", RUN_ID] + (
                ["--fail-at", "{{ 'after_promote' if params.fail_after_publish_once and ti.try_number == 1 else 'none' }}"]
                if replay else []), **common)
        ingest >> transform >> publish

        @task(task_id="verify_writers_stopped", trigger_rule="one_failed", retries=0, pool="shoplake")
        def verify_writers_stopped(run_label: str):
            from kubernetes import client, config
            config.load_incluster_config()
            pods = client.CoreV1Api().list_namespaced_pod(
                namespace=NAMESPACE, label_selector=f"shoplake-run={run_label}").items
            live = [pod.metadata.name for pod in pods if pod.status.phase in {"Pending", "Running", "Unknown"}]
            if live:
                raise AirflowException("Writer pods remain; preserve RUNNING ownership for reconciliation: " + ", ".join(live))

        verify = verify_writers_stopped(RUN_LABEL)
        [ingest, transform, publish] >> verify
        fail = KubernetesPodOperator(
            task_id="close_failed_run", name="shoplake-fail", image=INGESTION_IMAGE,
            cmds=["python", "-m", "shoplake"], arguments=["ops", "fail", "--run-id", RUN_ID],
            retries=0, **common)
        verify >> fail

        @task(task_id="failed_run", retries=0)
        def failed_run():
            # A successful cleanup leaf must never turn a failed DAG green.
            raise AirflowException("Pipeline failed; inspect the original failed task and start a new run after recovery")

        fail >> failed_run()
    return dag
