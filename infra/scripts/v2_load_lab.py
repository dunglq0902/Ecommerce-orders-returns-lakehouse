"""Run ShopLake V2 load trials in a fresh Compose project with loopback ports."""

import argparse
import json
from pathlib import Path
import subprocess
from uuid import uuid4

from v2_failover_drill import Stack, initialize_source, prepare


ROOT = Path(__file__).resolve().parents[2]


def run_trial(stack, image, mode, tag, profile, output):
    dataset = f"release-load-{mode}-{tag}"
    schema = f"v2_load_{mode}_{tag}"
    landing = f"s3://raw/release-load/{dataset}/"
    command = [
        "docker", "run", "--rm", "--memory", "1g", "--network", f"{stack.name}_default",
        "--env-file", str(stack.setup / ".runtime/container.env"), "--entrypoint", "python",
        "--mount", f"type=bind,source={ROOT / 'benchmarks'},target=/app/benchmarks,readonly",
        "--mount", f"type=bind,source={ROOT / 'src'},target=/app/src,readonly",
        "-e", "PYTHONPATH=/app/src", "-e", f"SCHEMA_PREFIX={schema}", "-e", f"TRINO_SCHEMA={schema}_bronze",
        image, "-m", "benchmarks.v2_load", "--mode", mode, "--dataset", dataset, "--landing-prefix", landing,
    ]
    if profile:
        command.extend(("--profile", profile))
    print(json.dumps({"mode": mode, "dataset": dataset, "schema_prefix": schema,
                      "compose_project": stack.name, "worker_image": image}), flush=True)
    with output.open("x", encoding="utf-8") as evidence:
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                              encoding="utf-8", errors="replace") as process:
            for line in process.stdout:
                evidence.write(line)
                evidence.flush()
                print(line, end="", flush=True)
        return process.returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("smoke", "normal", "peak"), action="append", required=True)
    parser.add_argument("--worker-image", required=True)
    parser.add_argument("--output", type=Path, required=True, help="A new private directory for generated config and logs")
    parser.add_argument("--profile", choices=("tiny", "development", "pilot", "standard"))
    args = parser.parse_args()
    if len(set(args.mode)) != len(args.mode):
        parser.error("Each mode may be specified once per invocation")
    tag = uuid4().hex[:10]
    folder = args.output.resolve()
    folder.mkdir(parents=True, exist_ok=False)
    projects = {mode: f"shoplake-load-{mode}-{tag}" for mode in args.mode}
    image_id = subprocess.check_output(["docker", "image", "inspect", args.worker_image, "--format", "{{.Id}}"], text=True).strip()
    revision = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    engine = subprocess.check_output(["docker", "info", "--format", "{{.MemTotal}} {{.NCPU}}"], text=True).split()
    provenance = {"runtime_revision": revision, "worker_image_id": image_id, "compose_projects": projects,
                  "docker_memory_bytes": int(engine[0]), "docker_cpus": int(engine[1]), "worker_memory_limit_bytes": 1073741824}
    (folder / "environment.json").write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(provenance), flush=True)
    results = {}
    for mode in args.mode:
        stack = Stack(prepare(folder / mode), projects[mode])
        with stack.active(("postgres", "seaweedfs", "lakekeeper")):
            initialize_source(stack)
            results[mode] = run_trial(stack, args.worker_image, mode, tag, args.profile, folder / f"{mode}.jsonl")
        (folder / "status.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    return int(any(results.values()))


if __name__ == "__main__":
    raise SystemExit(main())
