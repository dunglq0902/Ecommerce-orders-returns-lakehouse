"""Render a restricted production application bundle for existing managed services.

Never creates cloud resources or embeds credentials. The first schedule remains
suspended until the operator has completed the documented acceptance gates.
"""
import argparse
from ipaddress import ip_network
import json
from pathlib import Path
import re


def render(spec):
    namespace = spec["namespace"]
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,62}", namespace) or namespace in {"default", "kube-system", "shoplake"}:
        raise ValueError("Use a dedicated production namespace")
    if not re.fullmatch(r"[a-zA-Z0-9./:_-]+@sha256:[a-f0-9]{64}", spec["image"]):
        raise ValueError("Production image must be a registry reference pinned by digest")
    if not re.fullmatch(r"s3://[a-z0-9.-]+/[A-Za-z0-9_./-]+", spec["source"]):
        raise ValueError("source must be an S3 prefix")
    for name in ("writer_secret", "monitor_secret"):
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", spec[name]):
            raise ValueError("Invalid existing Secret reference")
    if spec["writer_secret"] == spec["monitor_secret"]:
        raise ValueError("Monitoring must use a separate read-only credential set")
    networks = [ip_network(value, strict=True) for value in spec["egress_cidrs"]]
    if not networks or any(n.prefixlen == 0 for n in networks):
        raise ValueError("Explicit dependency CIDRs are required; default routes are forbidden")
    settings = spec["settings"]
    from shoplake.config import Config
    from pydantic import SecretStr
    allowed = {f.alias for f in Config.model_fields.values()
               if "SecretStr" not in str(f.annotation)}
    if not set(settings) <= allowed:
        raise ValueError("Unknown or secret settings must not be placed in the ConfigMap")
    if settings.get("ENVIRONMENT") != "production" or settings.get("DBT_TARGET") != "prod":
        raise ValueError("Production environment and authenticated dbt target are required")
    # Validate non-secret settings with dummy secrets; never render these values.
    from shoplake.config import load_config
    load_config(environ={**settings, "S3_ACCESS_KEY_ID": "validation-only", "S3_SECRET_ACCESS_KEY": "validation-only",
                        "CATALOG_TOKEN": "validation-only", "TRINO_PASSWORD": "validation-only",
                        "OPS_POSTGRES_DSN": "postgresql://validation:validation@db.example/ops?sslmode=verify-full"})

    def resource(kind, name, spec_body=None, **extra):
        api = {"CronJob": "batch/v1", "Deployment": "apps/v1", "NetworkPolicy": "networking.k8s.io/v1"}.get(kind, "v1")
        obj = {"apiVersion": api, "kind": kind, "metadata": {"name": name, "namespace": namespace}, **extra}
        if spec_body is not None:
            obj["spec"] = spec_body
        return obj

    def pod(component, secret, args):
        env = [{"name": name, "value": value} for name, value in {
            "HOME": "/tmp", "TMPDIR": "/tmp", "DBT_TARGET_PATH": "/tmp/dbt-target",
            "DBT_LOG_PATH": "/tmp/dbt-logs", "PYTHONDONTWRITEBYTECODE": "1"}.items()]
        env.append({"name": "JOB_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.labels['batch.kubernetes.io/job-name']"}}})
        return {"metadata": {"labels": {"app": "shoplake", "component": component}}, "spec": {
            "serviceAccountName": "shoplake-" + component, "automountServiceAccountToken": False,
            "restartPolicy": "Never" if component == "pipeline" else "Always",
            "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                "fsGroup": 10001, "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [{"name": component, "image": spec["image"], "imagePullPolicy": "IfNotPresent",
                "command": ["python", "-m", "shoplake"], "args": args,
                "env": env, "envFrom": [{"configMapRef": {"name": "shoplake-config"}}, {"secretRef": {"name": secret}}],
                "securityContext": {"readOnlyRootFilesystem": True, "allowPrivilegeEscalation": False,
                                    "capabilities": {"drop": ["ALL"]}},
                "resources": {"requests": {"cpu": "250m", "memory": "256Mi", "ephemeral-storage": "4Gi"},
                              "limits": {"cpu": "2", "memory": "2Gi", "ephemeral-storage": "16Gi"}},
                "volumeMounts": [{"name": "scratch", "mountPath": "/tmp"}]}],
            "volumes": [{"name": "scratch", "emptyDir": {"sizeLimit": "16Gi"}}]}}

    ns = resource("Namespace", namespace)
    ns["metadata"] = {"name": namespace, "labels": {"pod-security.kubernetes.io/enforce": "restricted"}}
    items = [ns, resource("ConfigMap", "shoplake-config", data=settings)]
    items += [resource("ServiceAccount", "shoplake-" + name, automountServiceAccountToken=False) for name in ("pipeline", "monitor")]
    items.append(resource("CronJob", "shoplake-daily", {
        "schedule": "0 2 * * *", "timeZone": "Etc/UTC", "suspend": True,
        "concurrencyPolicy": "Forbid", "startingDeadlineSeconds": 1800,
        "successfulJobsHistoryLimit": 3, "failedJobsHistoryLimit": 5,
        "jobTemplate": {"spec": {"backoffLimit": 2, "activeDeadlineSeconds": 14400,
            "template": pod("pipeline", spec["writer_secret"], ["scheduled", "--input", spec["source"],
                "--lookback-days", "3", "--run-id", "$(JOB_NAME)"])}}}))
    monitor = pod("monitor", spec["monitor_secret"], ["monitor"])
    container = monitor["spec"]["containers"][0]
    container.update(ports=[{"name": "metrics", "containerPort": 9090}],
                     livenessProbe={"httpGet": {"path": "/livez", "port": 9090}},
                     readinessProbe={"httpGet": {"path": "/livez", "port": 9090}})
    # Keep metrics discoverable when upstream health fails; alert on the gauges.
    container["resources"] = {"requests": {"cpu": "50m", "memory": "128Mi"}, "limits": {"cpu": "500m", "memory": "512Mi"}}
    items += [resource("Deployment", "shoplake-monitor", {"replicas": 1,
                "selector": {"matchLabels": {"component": "monitor"}}, "template": monitor}),
              resource("Service", "shoplake-monitor", {"selector": {"component": "monitor"},
                "ports": [{"name": "metrics", "port": 9090, "targetPort": 9090}]}),
              resource("NetworkPolicy", "default-deny", {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]}),
              resource("NetworkPolicy", "dependencies", {"podSelector": {"matchLabels": {"app": "shoplake"}},
                "policyTypes": ["Egress"], "egress": [
                    {"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}}],
                     "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]},
                    {"to": [{"ipBlock": {"cidr": str(n)}} for n in networks],
                     "ports": [{"protocol": "TCP", "port": p} for p in (443, 8443, 5432)]}]}),
              resource("NetworkPolicy", "monitoring-ingress", {"podSelector": {"matchLabels": {"component": "monitor"}},
                "policyTypes": ["Ingress"], "ingress": [{"from": [{"namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": "monitoring"}}}], "ports": [{"protocol": "TCP", "port": 9090}]}]})]
    return {"apiVersion": "v1", "kind": "List", "items": items}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    bundle = render(json.loads(args.config.read_text(encoding="utf-8")))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(bundle, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"resources": len(bundle["items"]), "schedule_suspended": True}))


if __name__ == "__main__":
    main()
