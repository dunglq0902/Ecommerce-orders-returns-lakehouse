"""ShopLake V2 checkpoint windows on the existing Airflow 2.11 scheduler."""

from datetime import timedelta
from hashlib import sha256
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.timetables.interval import CronDataIntervalTimetable
from kubernetes.client import models as k8s
import pendulum


IMAGE = os.environ.get("SHOPLAKE_V2_WORKER_IMAGE", "shoplake-v2-worker:0.1.0")
NAMESPACE = os.environ.get("SHOPLAKE_NAMESPACE", "shoplake")
DATASET = os.environ.get("SHOPLAKE_V2_DATASET", "shoplake-tiny-v2")
SCHEMA_PREFIX = os.environ.get("SHOPLAKE_V2_SCHEMA_PREFIX", "v2_tiny")
LANDING_PREFIX = os.environ.get("SHOPLAKE_V2_LANDING_PREFIX", "s3://raw/v2/landing/shoplake-tiny-v2/")
OPS_SECRET = os.environ.get("SHOPLAKE_V2_OPS_SECRET")
SPOOL_PVC = os.environ.get("SHOPLAKE_V2_SPOOL_PVC")
RUN_KEY = "{{ (dag.dag_id ~ '|' ~ params.dataset ~ '|' ~ run_id) | v2_run_key }}"
LANDING_PATTERN = r"^s3://[a-z0-9][a-z0-9.-]*/[^?#]+/$"
COMMAND = ["/usr/local/bin/python", "-m", "shoplake.v2_runtime"]
CYCLE = ["cycle", "--dataset", "{{ params.dataset }}", "--landing-prefix", "{{ params.landing_prefix }}",
         "--jar", "/app/v2.jar", "--batch-limit", "{{ params.batch_limit }}",
         "--group-limit", "{{ params.group_limit }}", "--checkpoint-window", "{{ params.checkpoint_window }}"]


def run_key(identity):
    return "r_" + sha256(identity.encode()).hexdigest()[:30]


def params_for(mode):
    params = {
        "dataset": Param(DATASET, type="string", pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$"),
        "schema_prefix": Param(SCHEMA_PREFIX, type="string", pattern=r"^v2_[a-z0-9][a-z0-9_]{0,39}$"),
    }
    if mode != "maintenance":
        params.update(
            landing_prefix=Param(LANDING_PREFIX, type="string", pattern=LANDING_PATTERN),
            batch_limit=Param(2, type="integer", minimum=1, maximum=16),
            group_limit=Param(1, type="integer", minimum=1),
            checkpoint_window=Param(25_000, type="integer", minimum=1, maximum=250_000),
        )
    if mode == "bootstrap":
        params.update(
            snapshot_id=Param(type="string", minLength=1),
            high_watermark=Param(type="integer", minimum=0),
            snapshot_rows=Param(type="integer", minimum=1),
        )
    if mode == "replay":
        params["run_key"] = Param(type="string", pattern=r"^[a-z][a-z0-9_]{0,31}$",
                                  description="Use the original run key to resume the frozen checkpoint.")
    return params


def worker(task_id, arguments):
    environment = [
        k8s.V1EnvVar(name="SCHEMA_PREFIX", value="{{ params.schema_prefix }}"),
        k8s.V1EnvVar(name="TRINO_SCHEMA", value="{{ params.schema_prefix }}_bronze"),
    ]
    if OPS_SECRET:
        environment.append(k8s.V1EnvVar(
            name="OPS_POSTGRES_DSN",
            value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(
                key="OPS_POSTGRES_DSN", name=OPS_SECRET,
            )),
        ))
    pod_options = {}
    if SPOOL_PVC and arguments[0] == "cycle":
        environment.append(k8s.V1EnvVar(name="SHOPLAKE_V2_ACK_DIR", value="/spool/{{ params.dataset }}/acks"))
        pod_options = {
            "volumes": [k8s.V1Volume(name="source-spool", persistent_volume_claim=(
                k8s.V1PersistentVolumeClaimVolumeSource(claim_name=SPOOL_PVC)
            ))],
            "volume_mounts": [k8s.V1VolumeMount(name="source-spool", mount_path="/spool")],
            "security_context": k8s.V1PodSecurityContext(fs_group=10001),
        }
    return KubernetesPodOperator(
        task_id=task_id, name=f"shoplake-v2-{task_id}", namespace=NAMESPACE,
        image=IMAGE, image_pull_policy="IfNotPresent", cmds=COMMAND, arguments=arguments,
        service_account_name="shoplake-task", automount_service_account_token=False,
        in_cluster=True, get_logs=True, do_xcom_push=False, reattach_on_restart=True,
        startup_timeout_seconds=300, execution_timeout=timedelta(hours=2), pool="shoplake-v2",
        on_finish_action="delete_succeeded_pod",
        labels={"app": "shoplake-v2-worker", "shoplake-v2-run": RUN_KEY},
        env_vars=environment,
        env_from=[
            k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="shoplake-config")),
            k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="shoplake-secrets")),
            k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="shoplake-v2-worker")),
        ],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi", "ephemeral-storage": "256Mi"},
            limits={"cpu": "1", "memory": "1Gi", "ephemeral-storage": "2Gi"},
        ),
        container_security_context={"runAsNonRoot": True, "runAsUser": 10001,
                                    "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
        **pod_options,
    )


def build_dag(mode):
    schedule = CronDataIntervalTimetable("*/5 * * * *", timezone="UTC") if mode == "incremental" else None
    with DAG(
        dag_id=f"shoplake_v2_{mode}", schedule=schedule,
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), is_paused_upon_creation=True,
        catchup=False, max_active_runs=1, max_active_tasks=1, dagrun_timeout=timedelta(hours=6),
        default_args={"retries": 0}, params=params_for(mode), user_defined_filters={"v2_run_key": run_key},
        tags=["shoplake", "v2", mode],
    ) as dag:
        if mode == "bootstrap":
            migrate = worker("migrate", ["migrate"])
            register = worker("register_snapshot", [
                "init-dataset", "--dataset", "{{ params.dataset }}",
                "--snapshot-id", "{{ params.snapshot_id }}",
                "--high-watermark", "{{ params.high_watermark }}",
                "--snapshot-rows", "{{ params.snapshot_rows }}",
            ])
            migrate >> register >> worker("cycle", [*CYCLE, "--run-key", RUN_KEY])
        elif mode == "maintenance":
            worker("check_health", ["maintenance", "--dataset", "{{ params.dataset }}"])
        else:
            key = "{{ params.run_key }}" if mode == "replay" else RUN_KEY
            worker("cycle", [*CYCLE, "--run-key", key])
    return dag


bootstrap = build_dag("bootstrap")
incremental = build_dag("incremental")
replay = build_dag("replay")
maintenance = build_dag("maintenance")
