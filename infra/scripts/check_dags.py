"""Check the Airflow image with the production parser and serializer."""

import os
from pathlib import Path
from types import SimpleNamespace

from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.interval import CronDataIntervalTimetable
from jinja2 import Environment


def main():
    ops_secret = os.environ.get("SHOPLAKE_OPS_SECRET") or os.environ.get("SHOPLAKE_V2_OPS_SECRET")
    spool_pvc = os.environ.get("SHOPLAKE_SPOOL_PVC") or os.environ.get("SHOPLAKE_V2_SPOOL_PVC")
    bag = DagBag("/opt/airflow/dags", include_examples=False)
    assert not bag.import_errors, bag.import_errors
    expected_dags = {"shoplake_bootstrap", "shoplake_incremental", "shoplake_replay", "shoplake_maintenance"}
    assert expected_dags == set(bag.dags)
    for name in expected_dags:
        dag = bag.dags[name]
        assert Path(dag.fileloc).name == f"{name}.py", dag.fileloc
        assert dag.is_paused_upon_creation and dag.max_active_runs == 1
        SerializedDAG.to_dict(dag)
        for task in dag.tasks:
            assert task.pool == "shoplake" and task.retries == 0
            assert not task.automount_service_account_token
            if ops_secret:
                dsn = next(variable for variable in task.env_vars if variable.name == "OPS_POSTGRES_DSN")
                assert dsn.value_from.secret_key_ref.name == ops_secret
            if spool_pvc and task.task_id == "cycle":
                assert task.volumes[0].persistent_volume_claim.claim_name == spool_pvc
                ack = next(variable for variable in task.env_vars if variable.name == "SHOPLAKE_ACK_DIR")
                assert ack.value == "/spool/{{ params.dataset }}/acks"
    bootstrap = bag.dags["shoplake_bootstrap"]
    assert bootstrap.get_task("register_snapshot").upstream_task_ids == {"migrate"}
    assert bootstrap.get_task("cycle").upstream_task_ids == {"register_snapshot"}
    incremental = bag.dags["shoplake_incremental"]
    assert isinstance(incremental.timetable, CronDataIntervalTimetable)
    assert incremental.timetable.summary == "*/5 * * * *"
    env = Environment()
    env.filters.update(incremental.user_defined_filters)
    context = {"dag": incremental, "params": {"dataset": "tiny"}, "run_id": "scheduled__2026-12-04T02:00:00Z"}
    template = env.from_string(incremental.get_task("cycle").arguments[-1])
    key = template.render(**context)
    assert len(key) == 32 and key.startswith("r_")
    assert template.render(**context, ti=SimpleNamespace(try_number=2)) == key
    replay = bag.dags["shoplake_replay"]
    template = env.from_string(replay.get_task("cycle").arguments[-1])
    assert template.render(params={"run_key": key}) == key
    assert bag.dags["shoplake_maintenance"].get_task("check_health").arguments[0] == "maintenance"
    print("PASS: all DAGs parse and serialize; bootstrap order, schedule and replay validated")


if __name__ == "__main__":
    main()
