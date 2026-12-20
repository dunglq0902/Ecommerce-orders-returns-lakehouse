"""Submit a disposable lab verification Job and stream its logs."""

import json
import subprocess
from pathlib import Path
from time import perf_counter, sleep
from uuid import uuid4


def add_job_options(parser, default_image=None):
    parser.add_argument("--context", default="k3d-shoplake")
    parser.add_argument("--namespace", default="shoplake")
    parser.add_argument("--image", default=default_image, required=default_image is None)
    parser.add_argument("--node", help="Optional hostname of the worker's Kubernetes node.")
    parser.add_argument("--timeout", type=int, default=1200)


def launch_job(args, prefix, script, worker_args=(), *, environment=(), memory_limit="768Mi"):
    command = ["kubectl", "--context", args.context, "-n", args.namespace]
    name = f"{prefix}-{uuid4().hex[:10]}"
    node_selector = {"kubernetes.io/hostname": args.node} if args.node else {}
    container = {
        "name": "verify",
        "image": args.image,
        "imagePullPolicy": "IfNotPresent",
        "workingDir": "/app",
        "command": ["python", "-c", Path(script).read_text(encoding="utf-8"),
                    "--worker", name, *worker_args],
        "envFrom": [{"configMapRef": {"name": "shoplake-config"}},
                    {"secretRef": {"name": "shoplake-secrets"}}],
        "env": list(environment),
        "resources": {"requests": {"cpu": "100m", "memory": "256Mi"},
                      "limits": {"cpu": "1", "memory": memory_limit}},
        "securityContext": {"runAsNonRoot": True, "runAsUser": 10001,
                            "allowPrivilegeEscalation": False,
                            "capabilities": {"drop": ["ALL"]}},
    }
    labels = {"app": f"shoplake-{prefix}"}
    job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "labels": labels},
        "spec": {"backoffLimit": 0, "activeDeadlineSeconds": args.timeout,
                 "template": {"metadata": {"labels": labels},
                              "spec": {"restartPolicy": "Never",
                                       "automountServiceAccountToken": False,
                                       "nodeSelector": node_selector, "containers": [container]}}},
    }
    subprocess.run([*command, "create", "-f", "-"], input=json.dumps(job), text=True, check=True)
    print(f"Job {args.context}/{args.namespace}/{name} retains verification logs and results.", flush=True)
    target = f"job/{name}"
    deadline = perf_counter() + args.timeout + 15
    log_command = [*command, "logs", "-f", "--pod-running-timeout=180s", target]
    # Stream while the worker runs. Consult the Job for the worker exit status.
    logs = subprocess.run(log_command, timeout=args.timeout + 15, check=False)
    while perf_counter() < deadline:
        job_status = json.loads(subprocess.check_output([*command, "get", target, "-o", "json"]))
        for condition in job_status["status"].get("conditions", []):
            if condition["status"] == "True" and condition["type"] in {"Complete", "Failed"}:
                if logs.returncode != 0:
                    subprocess.run([*command, "logs", target], check=False)
                return int(condition["type"] == "Failed")
        sleep(2)
    raise RuntimeError(f"Job never reported a terminal state: {name}")
