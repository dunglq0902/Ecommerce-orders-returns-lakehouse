"""Render a ShopLake Kubernetes Job from lab parameters."""

import argparse
import json
import re


def matches(pattern):
    def parse(value):
        if re.fullmatch(pattern, value) is None:
            raise argparse.ArgumentTypeError(f"Expected a value matching {pattern}")
        return value

    return parse


def render_job(args):
    dataset = ["--dataset", args.dataset]
    cycle = [
        "cycle", *dataset, "--run-key", args.run_key, "--landing-prefix", args.landing_prefix,
        "--jar", "/app/shoplake.jar", "--batch-limit", str(args.batch_limit),
        "--group-limit", str(args.group_limit), "--checkpoint-window", str(args.checkpoint_window),
    ]
    env_from = [
        {"configMapRef": {"name": "shoplake-config"}},
        {"secretRef": {"name": "shoplake-secrets"}},
        {"configMapRef": {"name": "shoplake-worker"}},
    ]
    environment = [
        {"name": "SCHEMA_PREFIX", "value": args.schema_prefix},
        {"name": "TRINO_SCHEMA", "value": f"{args.schema_prefix}_bronze"},
    ]
    if args.ops_secret:
        environment.append({"name": "OPS_POSTGRES_DSN", "valueFrom": {
            "secretKeyRef": {"name": args.ops_secret, "key": "OPS_POSTGRES_DSN"},
        }})

    def container(name, arguments):
        return {
            "name": name,
            "image": args.image,
            "imagePullPolicy": "IfNotPresent",
            "command": ["/usr/local/bin/python", "-m", "shoplake.runtime"],
            "args": arguments,
            "envFrom": env_from,
            "env": list(environment),
            "resources": {"requests": {"cpu": "100m", "memory": "256Mi", "ephemeral-storage": "256Mi"},
                          "limits": {"cpu": "1", "memory": "1Gi", "ephemeral-storage": "2Gi"}},
            "securityContext": {"runAsNonRoot": True, "runAsUser": 10001,
                                "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
        }

    labels = {"app": "shoplake-worker", "shoplake-run": args.run_key}
    pod = {
        "restartPolicy": "Never",
        "serviceAccountName": "shoplake-task",
        "automountServiceAccountToken": False,
        "containers": [container("cycle", cycle)],
    }
    if args.node:
        pod["nodeSelector"] = {"kubernetes.io/hostname": args.node}
    if args.spool_pvc:
        pod["securityContext"] = {"fsGroup": 10001}
        pod["volumes"] = [{"name": "source-spool", "persistentVolumeClaim": {"claimName": args.spool_pvc}}]
        pod["containers"][0]["volumeMounts"] = [{"name": "source-spool", "mountPath": "/spool"}]
        pod["containers"][0]["env"].append({
            "name": "SHOPLAKE_ACK_DIR", "value": f"/spool/{args.dataset}/acks",
        })
    if args.command == "bootstrap":
        pod["initContainers"] = [
            container("migrate", ["migrate"]),
            container("register-snapshot", [
                "init-dataset", *dataset, "--snapshot-id", args.snapshot_id,
                "--high-watermark", str(args.high_watermark), "--snapshot-rows", str(args.snapshot_rows),
            ]),
        ]
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"generateName": f"shoplake-{args.command}-",
                     "namespace": args.namespace, "labels": labels},
        "spec": {"backoffLimit": 0, "activeDeadlineSeconds": 7200,
                 "template": {"metadata": {"labels": labels}, "spec": pod}},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for mode in ("bootstrap", "cycle"):
        job = commands.add_parser(mode)
        job.add_argument("--dataset", type=matches(r"[a-z0-9][a-z0-9_-]{0,62}"), required=True)
        job.add_argument("--schema-prefix", type=matches(r"(?:[a-z][a-z0-9_]{0,39}|v2_[a-z0-9][a-z0-9_]{0,39})"), required=True)
        job.add_argument("--run-key", type=matches(r"[a-z][a-z0-9_]{0,31}"), required=True)
        job.add_argument("--landing-prefix", type=matches(r"s3://[a-z0-9][a-z0-9.-]*/[^?#]+/"), required=True)
        job.add_argument("--batch-limit", type=int, choices=range(1, 17), default=2)
        job.add_argument("--group-limit", type=int, default=1)
        job.add_argument("--checkpoint-window", type=int, default=25_000)
        job.add_argument("--namespace", default="shoplake")
        job.add_argument("--image", default="shoplake-worker:0.1.0")
        job.add_argument("--ops-secret", help="Secret with OPS_POSTGRES_DSN for a separate control database.")
        job.add_argument("--spool-pvc", help="Shared source-spool PVC for durable writer acknowledgements.")
        job.add_argument("--node")
        if mode == "bootstrap":
            job.add_argument("--snapshot-id", required=True)
            job.add_argument("--high-watermark", type=int, required=True)
            job.add_argument("--snapshot-rows", type=int, required=True)
    args = parser.parse_args()
    if args.group_limit < 1 or not 1 <= args.checkpoint_window <= 250_000:
        parser.error("Use a positive group limit and a checkpoint window between 1 and 250000")
    if args.command == "bootstrap" and (
        not args.snapshot_id.strip() or args.high_watermark < 0 or args.snapshot_rows < 1
    ):
        parser.error("bootstrap needs a snapshot ID, nonnegative high watermark and positive row count")
    print(json.dumps(render_job(args), indent=2))


if __name__ == "__main__":
    main()
