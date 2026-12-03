"""Render/apply the enterprise settings measured on the former single-node lab.

This targets only k3d-shoplake. Run before a pipeline starts: applying changes
restarts Trino. It is a local capacity profile, not a production HA deployment.
"""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    kube = ["kubectl", "--context", "k3d-shoplake", "-n", "shoplake"]
    data = {name: (ROOT / "infra/trino/enterprise" / name).read_text()
            for name in ("config.properties", "jvm.config")}
    changes = [
        ("deployment", "seaweedfs", json.loads((ROOT / "infra/k8s/enterprise-seaweed-patch.json").read_text())),
        ("configmap", "trino-config", {"data": data}),
        ("configmap", "shoplake-config", {"data": {"DBT_STAGING_MATERIALIZATION": "table"}}),
        ("deployment", "trino", {"spec": {"template": {
            "metadata": {"annotations": {"shoplake/enterprise-config": sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()}},
            "spec": {"containers": [{"name": "trino", "resources": {
                "requests": {"cpu": "500m", "memory": "2Gi"},
                "limits": {"cpu": "3", "memory": "3840Mi"}}}]}}}}),
    ]
    if not args.apply:
        print(json.dumps(changes, indent=2))
        return
    # Check ownership inside the lab database without reading any credentials.
    owners = subprocess.check_output([*kube, "exec", "deployment/postgres", "--", "psql",
        "-U", "postgres", "-d", "ops", "-At", "-c",
        "SELECT count(*) FROM ops.pipeline_runs WHERE status='RUNNING'"], text=True).strip()
    if owners != "0":
        raise ValueError("Finish or reconcile the active owner before restarting Trino")
    runtime = ROOT / "infra/.runtime"
    for kind, name, patch in changes:
        path = runtime / (name + "-enterprise-patch.json")
        path.write_text(json.dumps(patch), encoding="utf-8")
        subprocess.run([*kube, "patch", kind, name, "--type=strategic", "--patch-file", str(path)], check=True)
    subprocess.run([*kube, "rollout", "status", "deployment/trino", "--timeout=180s"], check=True)
    subprocess.run([*kube, "rollout", "status", "deployment/seaweedfs", "--timeout=180s"], check=True)


if __name__ == "__main__":
    main()
