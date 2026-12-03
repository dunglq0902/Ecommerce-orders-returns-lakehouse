"""Validate real Airflow imports, serialization and the daily UTC date window."""
import pendulum
from airflow.models.dagbag import DagBag
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.base import TimeRestriction
from airflow.timetables.interval import CronDataIntervalTimetable

bag = DagBag("/opt/airflow/dags", include_examples=False)
assert not bag.import_errors, bag.import_errors
assert set(bag.dags) == {"shoplake_daily", "shoplake_replay"}
for dag in bag.dags.values():
    SerializedDAG.to_dict(dag)
daily = bag.dags["shoplake_daily"]
assert isinstance(daily.timetable, CronDataIntervalTimetable)
info = daily.timetable.next_dagrun_info(
    last_automated_data_interval=None,
    restriction=TimeRestriction(
        earliest=pendulum.datetime(2026, 9, 1, 2, tz="UTC"), latest=None, catchup=True
    ),
)
assert info.run_after == pendulum.datetime(2026, 9, 2, 2, tz="UTC")
assert info.data_interval.start.strftime("%Y-%m-%d") == "2026-09-01"
replay = bag.dags["shoplake_replay"]
from jinja2 import Environment
from types import SimpleNamespace
env = Environment()
for attempt, expected in ((1, "after_promote"), (2, "none")):
    context = {"params": {"fail_after_publish_once": True}, "ti": SimpleNamespace(try_number=attempt)}
    assert env.from_string(replay.get_task("publish").arguments[-1]).render(**context) == expected
print("PASS: both DAGs import/serialize; daily at 02:00 UTC selects the previous UTC date")
