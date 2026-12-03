"""Run inside Airflow to clear stopped tasks in one DAG run.

The operator must first verify no live writer pods remain. Audit ownership and
the original run ID are retained so ingestion reconciles existing commits.
"""
import argparse
import json

from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance, clear_task_instances
from airflow.utils.session import create_session
from sqlalchemy import select


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--task-id", action="append", help="Only these stopped tasks; permits a running DAG with its scheduler stopped")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    with create_session() as session:
        run = session.scalar(select(DagRun).where(DagRun.dag_id == args.dag_id, DagRun.run_id == args.run_id))
        if run is None or (run.state not in {"failed", "success"} and not args.task_id):
            raise ValueError("Expected exactly one finished DAG run")
        query = select(TaskInstance).where(TaskInstance.dag_id == args.dag_id, TaskInstance.run_id == args.run_id)
        if args.task_id:
            query = query.where(TaskInstance.task_id.in_(args.task_id))
        tasks = list(session.scalars(query.with_for_update()))
        if args.task_id and {t.task_id for t in tasks} != set(args.task_id):
            raise ValueError("Requested task IDs do not match this run")
        if not tasks or any(t.state in {"running", "queued", "scheduled", "restarting"} for t in tasks):
            raise ValueError("Task instances are not stopped")
        print(json.dumps({"dag_id": run.dag_id, "run_id": run.run_id, "previous_state": run.state,
                          "tasks": {t.task_id: t.state for t in tasks}, "apply": args.apply}))
        if args.apply:
            clear_task_instances(tasks, session=session)


if __name__ == "__main__":
    main()
