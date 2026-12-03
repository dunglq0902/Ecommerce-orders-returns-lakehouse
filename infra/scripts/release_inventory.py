"""Record source hashes, local image identities and completed acceptance evidence.

No credentials, runtime env files, datasets or image environment variables are
included. Local image IDs are not a substitute for a pushed registry digest.
"""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import tomllib
import zipfile

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--archive", type=Path, help="Optional source/evidence ZIP; excludes datasets and runtime secrets")
    args = parser.parse_args()
    names = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"], cwd=ROOT).decode().split("\0")
    source = {name: sha256((ROOT / name).read_bytes()).hexdigest() for name in sorted(set(names)) if name and (ROOT / name).is_file()}
    images = {}
    for ref in ["shoplake-ingestion:0.2.0-final", "shoplake-dbt:0.2.0-final",
                "shoplake-dashboard:0.2.0-final", "shoplake-airflow:2.11.2"]:
        info = json.loads(subprocess.check_output(["docker", "image", "inspect", ref]))[0]
        images[ref] = {k: info.get(k) for k in ("Id", "RepoDigests", "Architecture", "Os", "Created")}
    evidence = {}
    gates = {
        "enterprise1m-verified.json": "match", "enterprise1m-recovery-verified.json": "passed",
        "enterprise1m-dashboard.json": "passed", "enterprise1m-health.json": "healthy",
        "enterprise-backup.json": "verified", "enterprise-restore.json": "verified",
        "enterprise-restore-counts.json": "passed", "enterprise1m-read-load.json": "passed",
        "enterprise-final-image-source.json": "passed", "enterprise-final-runtime.json": "passed",
        "enterprise1m-dashboard-final.json": "passed", "enterprise1m-health-final.json": "healthy",
    }
    for name in ("enterprise1m-generation.json", "enterprise1m-airflow.json", "enterprise1m-verified.json",
                 "enterprise1m-recovery-verified.json", "enterprise1m-dashboard.json", "enterprise1m-health.json",
                 "enterprise-backup.json", "enterprise-restore.json", "enterprise-restore-counts.json",
                 "enterprise1m-read-load.json", "enterprise-linux-release-tests.log",
                 "production-server-dry-run.txt", "enterprise-dbt-production-parse.log",
                 "enterprise-final-image-source.json", "enterprise-final-runtime.json",
                 "enterprise1m-dashboard-final.json", "enterprise1m-health-final.json",
                 "enterprise-dbt-final-parse.log", "enterprise-dag-final-check.log"):
        path = ROOT / "evidence" / name
        if not path.is_file():
            raise ValueError("Required acceptance evidence is missing: " + name)
        if name in gates and json.loads(path.read_bytes()).get(gates[name]) is not True:
            raise ValueError("Acceptance gate did not pass: " + name)
        if name == "enterprise1m-airflow.json" and json.loads(path.read_bytes())["dag"]["state"] != "success":
            raise ValueError("Airflow acceptance did not succeed")
        if name == "enterprise-linux-release-tests.log":
            summary = path.read_text(encoding="utf-8-sig").strip().splitlines()[-1]
            if not re.fullmatch(r"[1-9]\d* passed(?:, \d+ skipped)? in [\d.]+s(?: \([\d:]+\))?", summary):
                raise ValueError("Linux test log does not end with a successful pytest summary")
        evidence[name] = sha256(path.read_bytes()).hexdigest()
    result = {"created_at": datetime.now(timezone.utc).isoformat(),
              "version": tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"],
              "scope": "local production candidate; no registry push or cloud deployment",
              "source_sha256": source, "local_images": images, "evidence_sha256": evidence}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    if args.archive:
        args.archive.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(args.archive, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name in source:
                archive.write(ROOT / name, name)
            for name in evidence:
                archive.write(ROOT / "evidence" / name, "evidence/" + name)
            archive.write(args.output, "release-inventory.json")
    print(json.dumps({"source_files": len(source), "images": len(images), "evidence_files": len(evidence),
                      "archive": str(args.archive) if args.archive else None}))


if __name__ == "__main__":
    main()
