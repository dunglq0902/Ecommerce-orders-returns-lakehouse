"""Render an isolated V2 source Job or producer Deployment on the lab spool."""

import argparse
import json
from pathlib import PurePosixPath
import re


def render(args):
    directory = str(PurePosixPath("/spool") / args.dataset)
    generated = ["--profile", args.profile, "--dataset", args.dataset, "--spool", directory,
                 "--seed", str(args.seed), "--high-watermark", str(args.high_watermark),
                 "--batch-rows", str(args.batch_rows)]
    service = args.mode in ("producer", "continuous")
    if args.mode == "producer":
        command = ["produce", "--spool", directory, "--landing-uri", args.landing_prefix, "--watch",
                   "--rate", str(args.rate), "--ack-dir", f"{directory}/acks",
                   "--max-unacked-batches", str(args.max_unacked_batches)]
    else:
        command = ["generate", args.mode, *generated]
        if args.mode == "history" and args.events is not None:
            command.extend(("--events", str(args.events)))
        if args.mode == "continuous":
            command.extend(("--landing-uri", args.landing_prefix, "--rate", str(args.rate),
                            "--from-position", str(args.from_position), "--chunk-events", str(args.chunk_events)))

    labels = {"app": "shoplake-v2-source", "shoplake-source": args.name}
    pod = {
        "restartPolicy": "Always" if service else "Never",
        "serviceAccountName": "shoplake-task", "automountServiceAccountToken": False,
        "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "fsGroup": 10001},
        "containers": [{
            "name": "source", "image": args.image, "imagePullPolicy": "IfNotPresent",
            "command": ["java", "-jar", "/app/v2-source.jar"], "args": command,
            "envFrom": [{"configMapRef": {"name": "shoplake-config"}}, {"secretRef": {"name": "shoplake-secrets"}}],
            "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
            "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
            "volumeMounts": [{"name": "spool", "mountPath": "/spool"}],
        }],
        "volumes": [{"name": "spool", "persistentVolumeClaim": {"claimName": args.pvc}}],
    }
    template = {"metadata": {"labels": labels}, "spec": pod}
    spec = {"template": template}
    if service:
        spec.update(replicas=1, selector={"matchLabels": labels}, strategy={"type": "Recreate"})
    else:
        spec.update(backoffLimit=0, activeDeadlineSeconds=7200)
    return {"apiVersion": "apps/v1" if service else "batch/v1", "kind": "Deployment" if service else "Job",
            "metadata": {"name": args.name, "namespace": args.namespace, "labels": labels}, "spec": spec}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("snapshot", "history", "producer", "continuous"))
    parser.add_argument("--name", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--namespace", default="shoplake")
    parser.add_argument("--image", default="shoplake-v2-worker:0.1.0")
    parser.add_argument("--pvc", default="shoplake-v2-source-spool")
    parser.add_argument("--profile", default="tiny", choices=("tiny", "development", "pilot", "standard"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--high-watermark", type=int, default=0)
    parser.add_argument("--events", type=int)
    parser.add_argument("--from-position", type=int)
    parser.add_argument("--chunk-events", type=int, default=1000)
    parser.add_argument("--batch-rows", type=int, default=25000)
    parser.add_argument("--landing-prefix")
    parser.add_argument("--rate", type=int, default=200)
    parser.add_argument("--max-unacked-batches", type=int, default=8)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", args.dataset) or not re.fullmatch(r"[a-z][a-z0-9-]{0,61}[a-z0-9]", args.name):
        parser.error("Use a valid dataset ID and Kubernetes name")
    if args.mode in ("producer", "continuous") and not re.fullmatch(r"s3://[a-z0-9][a-z0-9.-]*/[^?#]+/", args.landing_prefix or ""):
        parser.error("Producer requires a destination S3 landing prefix")
    if args.high_watermark < 0 or not 1 <= args.batch_rows <= 25000 or args.rate < 0 or args.max_unacked_batches < 1:
        parser.error("Invalid watermark, batch size, rate or backpressure limit")
    if args.mode == "continuous" and (args.from_position is None or args.from_position <= args.high_watermark
                                      or args.chunk_events < 1 or args.rate < 1):
        parser.error("Continuous mode requires a start position above H, a positive chunk size and a positive rate")
    print(json.dumps(render(args), indent=2))


if __name__ == "__main__":
    main()
