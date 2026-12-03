"""Production orchestration shared by the CLI and Kubernetes task pods."""

from datetime import date
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from time import perf_counter

from trino.dbapi import connect
from trino.auth import BasicAuthentication

from shoplake.bronze import Bronze, ingest_batch
from shoplake.batch_staging import staged_batches
from shoplake.errors import LakehouseError, QualityError
from shoplake.object_store import ObjectStore, load_batch, load_manifest, s3_location
from shoplake.ops import Ops
from shoplake.reports import DAILY, PRODUCT, Reports


def trino_query(config, sql):
    connection = connect(
        host=config.trino_host, port=config.trino_port, user=config.trino_user,
        http_scheme=config.trino_http_scheme, catalog=config.trino_catalog,
        schema=config.trino_schema, timezone="UTC",
        auth=BasicAuthentication(config.trino_user, config.trino_password.get_secret_value())
             if config.trino_password else None,
        request_timeout=60, max_attempts=3,
    )
    try:
        cursor = connection.cursor()
        cursor.execute(sql)
        rows = cursor.fetchall()
        columns = [column[0] for column in cursor.description] if cursor.description else []
        return [dict(zip(columns, row, strict=True)) for row in rows]
    finally:
        connection.close()


class Pipeline:
    def __init__(self, config):
        self.config = config
        self.ops = Ops(config)
        self.store = ObjectStore(config)
        self.reports = Reports(config, self.store, self.ops)

    def ingest(self, locations, run_id, fault=None, on_batch=None):
        # Validate every requested input before writing even the first batch.
        with staged_batches(locations, lambda location: load_batch(location, self.store)) as batches, self.ops.lock():
            self.ops.assert_owner(run_id)
            if self.reports.exists(run_id):
                self.reports.verify(run_id)
                return []
            bronze = Bronze(self.config)
            results = []
            for batch in batches:
                started = perf_counter()
                result = ingest_batch(self.config, self.ops, self.store, bronze, batch, run_id, fault)
                result["elapsed_seconds"] = round(perf_counter() - started, 3)
                results.append(result)
                if on_batch is not None:
                    on_batch(result)
                del batch
            return results

    def transform(self, run_id, source_prefix=None):
        with self.ops.lock():
            run = self.ops.assert_owner(run_id)
            if self.reports.exists(run_id):
                self.reports.verify(run_id)
                return {"resumed": True}
            project = Path(os.environ.get("DBT_PROJECT_DIR", "dbt")).resolve()
            executable = os.environ.get("DBT_EXECUTABLE") or shutil.which("dbt")
            if not executable:
                candidate = Path(".venv-dbt") / ("Scripts/dbt.exe" if os.name == "nt" else "bin/dbt")
                if candidate.exists():
                    executable = str(candidate.resolve())
            if not executable:
                raise LakehouseError("dbt executable is missing; install dbt/requirements.txt in .venv-dbt or set DBT_EXECUTABLE")
            # Windows' signed Python launcher works on hosts where generated
            # console-script .exe launchers are blocked by application control.
            executable_path = Path(executable)
            if os.name == "nt" and executable_path.name.lower() == "dbt.exe" and executable_path.with_name("python.exe").exists():
                command_prefix = [str(executable_path.with_name("python.exe")), "-m", "dbt.cli.main"]
            else:
                command_prefix = [str(executable_path)]
            environment = dict(os.environ)
            for field, value in self.config:
                if value is not None:
                    environment[field.upper()] = value.get_secret_value() if hasattr(value, "get_secret_value") else str(value)
            model_variables = {"pipeline_run_id": run_id, "pipeline_started_at": run["started_at"].isoformat()}
            if source_prefix is not None:
                from shoplake.audit import identifier
                model_variables["bronze_schema"] = f"{identifier(source_prefix)}_bronze"
            variables = json.dumps(model_variables)
            steps = [
                ("run", "staging"), ("test", "premerge"), ("run", "silver"),
                ("test", "quality"), ("run", "gold"), ("test", "gold_quality"),
            ]
            for command, tag in steps:
                self.ops.stage(run_id, f"DBT_{tag.upper()}")
                started = perf_counter()
                completed = subprocess.run(
                    [*command_prefix, command, "--project-dir", str(project),
                     "--profiles-dir", str(self.config.dbt_profiles_dir.resolve()),
                     "--target", self.config.dbt_target, "--vars", variables, "--select", f"tag:{tag}"],
                    env=environment, check=False, timeout=3600,
                )
                print(json.dumps({"event": "dbt_stage_finished", "run_id": run_id,
                                  "stage": tag, "return_code": completed.returncode,
                                  "elapsed_seconds": round(perf_counter() - started, 3)}),
                      file=sys.stderr, flush=True)
                if completed.returncode:
                    raise QualityError(f"dbt {command} {tag} failed; publication stopped")
            self.ops.stage(run_id, "QUALITY_PASSED")
            return {"quality": "passed"}

    def publish(self, run_id, fault=None):
        with self.ops.lock():
            row = self.ops.get(run_id)
            if row["status"] == "SUCCEEDED":
                return self.reports.verify(run_id)[0]
            self.ops.assert_owner(run_id)
            if not self.reports.exists(run_id):
                data = {}
                for name, columns in (("daily", DAILY), ("product", PRODUCT)):
                    qualified = f'"{self.config.trino_catalog}"."{self.config.schema_prefix}_gold"."gold_{name}_sales"'
                    data[name] = trino_query(self.config, f"SELECT {','.join(columns)} FROM {qualified}")
                self.reports.export(run_id, data["daily"], data["product"], fault)
            return self.reports.promote(run_id, fault)

    def run(self, locations, run_id, fault=None):
        self.ops.init()
        row = self.ops.begin(run_id)
        if row["status"] == "SUCCEEDED":
            return self.reports.verify(run_id)[0]
        # Retry after immutable manifest creation never runs ingestion/dbt again.
        if not self.reports.exists(run_id):
            self.ingest(locations, run_id, fault)
            self.transform(run_id)
        return self.publish(run_id, fault)

    def rebuild(self, source_prefix, run_id):
        if source_prefix == self.config.schema_prefix:
            raise LakehouseError("A rebuild must use a different target namespace")
        self.ops.init()
        row = self.ops.begin(run_id)
        if row["status"] == "SUCCEEDED":
            return self.reports.verify(run_id)[0]
        self.transform(run_id, source_prefix)
        return self.publish(run_id)

    def discover(self, source, start_date=None, end_date=None):
        if start_date and end_date and start_date > end_date:
            raise LakehouseError("start-date must not be after end-date")
        if source.startswith("s3://"):
            bucket, prefix = s3_location(source)
            locations = [f"s3://{bucket}/{key}" for key in self.store.list(bucket, prefix.rstrip("/") + "/")
                         if key.endswith(".manifest.json") or key.endswith("/manifest.json")]
        else:
            root = Path(source)
            if not root.is_dir():
                raise LakehouseError("Replay input must be an existing manifest directory or S3 prefix")
            locations = [str(p) for p in root.rglob("*.json") if p.name.endswith(".manifest.json") or p.name == "manifest.json"]
        result = []
        for location in locations:
            manifest = load_manifest(location, self.store)
            # Replay is explicitly based on delivery UTC date, not event/cohort date.
            received_date = manifest.received_at.date()
            if (start_date is None or received_date >= start_date) and (end_date is None or received_date <= end_date):
                result.append((manifest.received_at, manifest.batch_id, location))
        return [entry[2] for entry in sorted(result)]
