"""Read-only service and publication health; no credentials or payloads in metrics."""

from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock, Thread
from time import sleep, time

from shoplake.ops import Ops
from shoplake.object_store import ObjectStore, digest


def assess_runs(rows, now, max_age_seconds, max_running_seconds=14400):
    successes = [r for r in rows if r["status"] == "SUCCEEDED" and r["finished_at"] is not None]
    last = max(successes, key=lambda r: r["finished_at"], default=None)
    running = [max(0, (now - r["started_at"]).total_seconds()) for r in rows if r["status"] == "RUNNING"]
    newest = max(rows, key=lambda r: r["started_at"], default=None)
    age = (now - last["finished_at"]).total_seconds() if last else None
    return {
        "fresh": age is not None and 0 <= age <= max_age_seconds,
        "latest_run_ok": newest is not None and newest["status"] != "FAILED",
        "writer_not_stalled": max(running, default=0) <= max_running_seconds,
        "last_success_timestamp": last["finished_at"].timestamp() if last else 0,
        "running_seconds": max(running, default=0),
        "last_success_run_id": last["run_id"] if last else None,
    }


def check_health(config, max_age_seconds=172800):
    from shoplake.pipeline import trino_query
    now = datetime.now(timezone.utc)
    checks, metrics = {}, {"last_success_timestamp": 0, "running_seconds": 0}
    last = None
    try:
        with Ops(config).connect() as db:
            rows = db.execute("""SELECT run_id,status,started_at,finished_at
                FROM ops.pipeline_runs WHERE warehouse_id=%s AND schema_prefix=%s
                AND (status='RUNNING' OR run_id IN (
                    SELECT run_id FROM ops.pipeline_runs WHERE warehouse_id=%s AND schema_prefix=%s
                    ORDER BY started_at DESC LIMIT 100))""",
                (config.warehouse_id, config.schema_prefix, config.warehouse_id, config.schema_prefix)).fetchall()
            state = assess_runs(rows, now, max_age_seconds)
            owner = db.execute("""SELECT extract(epoch FROM (clock_timestamp()-started_at)) age
                FROM ops.pipeline_runs WHERE warehouse_id=%s AND status='RUNNING'""",
                (config.warehouse_id,)).fetchone()
        checks["postgres"] = True
        checks.update({key: state[key] for key in ("fresh", "latest_run_ok", "writer_not_stalled")})
        if owner and owner["age"] > 14400:
            checks["writer_not_stalled"] = False
        metrics.update({key: state[key] for key in metrics})
        last = state["last_success_run_id"]
    except Exception:
        checks["postgres"] = False
    try:
        store = ObjectStore(config)
        pointer = json.loads(store.require(config.s3_reports_bucket, f"{config.schema_prefix}/latest.json"))
        checks["publication"] = pointer.get("run_id") == last and last is not None
        expected_key = f"{config.schema_prefix}/runs/{last}/manifest.json"
        if pointer.get("manifest_key") != expected_key:
            checks["publication"] = False
        else:
            manifest_bytes = store.require(config.s3_reports_bucket, expected_key)
            checks["publication"] = (checks["publication"] and digest(manifest_bytes) == pointer.get("manifest_sha256")
                                     and json.loads(manifest_bytes).get("run_id") == last)
        # This health probe checks the published pointer; full CSV checksums are
        # checked at publish and acceptance, not downloaded by every scrape.
    except Exception:
        checks["publication"] = False
    try:
        checks["trino"] = trino_query(config, "SELECT 1 AS ok") == [{"ok": 1}]
    except Exception:
        checks["trino"] = False
    return {"healthy": all(checks.values()), "checked_at": now.isoformat(),
            "checks": checks, "metrics": metrics}


def prometheus(result, prefix):
    lines = [f'shoplake_healthy{{schema="{prefix}"}} {int(result["healthy"])}']
    for check, passed in sorted(result["checks"].items()):
        lines.append(f'shoplake_check{{schema="{prefix}",check="{check}"}} {int(passed)}')
    for name, value in sorted(result["metrics"].items()):
        lines.append(f'shoplake_{name}{{schema="{prefix}"}} {value}')
    return "\n".join(lines) + "\n"


def serve(config, port=9090, max_age_seconds=172800):
    state, lock = {}, Lock()

    def refresh():
        while True:
            try:
                result = check_health(config, max_age_seconds)
            except Exception:
                result = {"healthy": False, "checks": {"collector": False}, "metrics": {}}
            with lock:
                state.update(result=result, completed=time())
            sleep(30)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/livez":
                status, body, content = 200, "alive\n", "text/plain"
            elif self.path in {"/metrics", "/healthz"}:
                with lock:
                    result = dict(state.get("result", {"healthy": False, "checks": {}, "metrics": {}}))
                    result["healthy"] = result["healthy"] and time() - state.get("completed", 0) < 180
                content = "text/plain; version=0.0.4" if self.path == "/metrics" else "application/json"
                status = 200 if self.path == "/metrics" or result["healthy"] else 503
                body = prometheus(result, config.schema_prefix) if self.path == "/metrics" else json.dumps(result)
            else:
                status, body, content = 404, "not found\n", "text/plain"
            self.send_response(status)
            self.send_header("Content-Type", content)
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *_):
            pass

    Thread(target=refresh, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
