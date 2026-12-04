"""Check the Airflow V2 image with the production parser and serializer."""

import os
from types import SimpleNamespace

from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.interval import CronDataIntervalTimetable
from jinja2 import Environment


def main():
    bag = DagBag("/opt/airflow/dags", include_examples=False)
    assert not bag.import_errors, bag.import_errors
    v2 = {"shoplake_v2_bootstrap", "shoplake_v2_incremental", "shoplake_v2_replay", "shoplake_v2_maintenance"}
    assert v2 | {"shoplake_daily", "shoplake_replay"} <= set(bag.dags)
    for name in v2:
        dag = bag.dags[name]
        assert dag.is_paused_upon_creation and dag.max_active_runs == 1
        SerializedDAG.to_dict(dag)
        for task in dag.tasks:
            assert task.pool == "shoplake-v2" and task.retries == 0
            assert not task.automount_service_account_token
            if os.environ.get("SHOPLAKE_V2_OPS_SECRET"):
                dsn = next(variable for variable in task.env_vars if variable.name == "OPS_POSTGRES_DSN")
                assert dsn.value_from.secret_key_ref.name == os.environ["SHOPLAKE_V2_OPS_SECRET"]
            if os.environ.get("SHOPLAKE_V2_SPOOL_PVC") and task.task_id == "cycle":
                assert task.volumes[0].persistent_volume_claim.claim_name == os.environ["SHOPLAKE_V2_SPOOL_PVC"]
                ack = next(variable for variable in task.env_vars if variable.name == "SHOPLAKE_V2_ACK_DIR")
                assert ack.value == "/spool/{{ params.dataset }}/acks"
    bootstrap = bag.dags["shoplake_v2_bootstrap"]
    assert bootstrap.get_task("register_snapshot").upstream_task_ids == {"migrate"}
    assert bootstrap.get_task("cycle").upstream_task_ids == {"register_snapshot"}
    incremental = bag.dags["shoplake_v2_incremental"]
    assert isinstance(incremental.timetable, CronDataIntervalTimetable)
    assert incremental.timetable.summary == "*/5 * * * *"
    env = Environment()
    env.filters.update(incremental.user_defined_filters)
    context = {"dag": incremental, "params": {"dataset": "tiny"}, "run_id": "scheduled__2026-12-04T02:00:00Z"}
    template = env.from_string(incremental.get_task("cycle").arguments[-1])
    key = template.render(**context)
    assert len(key) == 32 and key.startswith("r_")
    assert template.render(**context, ti=SimpleNamespace(try_number=2)) == key
    replay = bag.dags["shoplake_v2_replay"]
    template = env.from_string(replay.get_task("cycle").arguments[-1])
    assert template.render(params={"run_key": key}) == key
    assert bag.dags["shoplake_v2_maintenance"].get_task("check_health").arguments[0] == "maintenance"
    print("PASS: all V2 DAGs parse and serialize with both v1 DAGs; bootstrap order, schedule and replay validated")


if __name__ == "__main__":
    main()
