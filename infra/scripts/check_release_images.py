"""Confirm installed application code in local candidate images matches the source."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
IMAGES = {
    "shoplake-ingestion:0.2.0-final": {},
    "shoplake-dbt:0.2.0-final": {
        **{str(p.relative_to(ROOT)).replace("\\", "/"): str(p.relative_to(ROOT)).replace("\\", "/")
           for p in (ROOT / "dbt").rglob("*.sql") if "target" not in p.parts},
        "dbt/dbt_project.yml": "dbt/dbt_project.yml",
        "dbt/profiles.yml.example": "dbt/profiles.yml",
    },
    "shoplake-dashboard:0.2.0-final": {"dashboard/app.py": "dashboard/app.py"},
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    expected = {p.relative_to(ROOT / "src/shoplake").as_posix(): sha256(p.read_bytes()).hexdigest()
                for p in (ROOT / "src/shoplake").rglob("*.py")}
    images = {}
    for ref, assets in IMAGES.items():
        script = """
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import shoplake
root = Path(shoplake.__file__).parent
result = {'version': version('shoplake'), 'package': {
    p.relative_to(root).as_posix(): sha256(p.read_bytes()).hexdigest() for p in root.rglob('*.py')},
    'assets': {}}
""" + "assets = " + repr(assets) + "\n" + """
for name, path in assets.items():
    result['assets'][name] = sha256((Path('/app') / path).read_bytes()).hexdigest()
print(json.dumps(result))
"""
        observed = json.loads(subprocess.check_output([
            "docker", "run", "--rm", "--read-only", "--network=none", "--entrypoint", "python", ref, "-c", script
        ]))
        if observed["package"] != expected:
            raise ValueError("Installed application source differs: " + ref)
        for name, checksum in observed["assets"].items():
            if checksum != sha256((ROOT / name).read_bytes()).hexdigest():
                raise ValueError("Runtime asset differs: " + ref + " " + name)
        images[ref] = {"version": observed["version"], "package_files": len(expected),
                       "runtime_assets": len(assets), "source_matches": True}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"passed": True, "images": images}, indent=2) + "\n")
    print(json.dumps({"passed": True, "images": len(images)}))


if __name__ == "__main__":
    main()
