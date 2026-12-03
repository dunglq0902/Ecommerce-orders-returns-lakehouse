"""Compare every user table's row count in original and isolated restored lab DBs."""
import argparse
import json
from pathlib import Path
import re
import subprocess


def counts(database):
    command = ["kubectl", "--context", "k3d-shoplake",
               "-n", "shoplake", "exec", "-i", "deployment/postgres", "--", "psql", "-U", "postgres",
               "-d", database, "-At", "-v", "ON_ERROR_STOP=1"]
    sql = r"""SELECT format('SELECT %L, count(*) FROM %I.%I;',
        table_schema || '.' || table_name, table_schema, table_name)
        FROM information_schema.tables WHERE table_type='BASE TABLE'
        AND table_schema NOT IN ('pg_catalog','information_schema')
        ORDER BY table_schema, table_name
\gexec
"""
    raw = subprocess.check_output(command, input=sql.encode()).decode()
    return {key: int(value) for key, value in (line.rsplit("|", 1) for line in raw.splitlines() if line)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restore-prefix", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"restore_[a-z0-9_]{1,40}", args.restore_prefix):
        raise ValueError("Expected an isolated restore_ prefix")
    databases = {}
    for name in ("catalog", "ops"):
        original, restored = counts(name), counts(args.restore_prefix + "_" + name)
        assert original and original == restored, name
        databases[name] = {"tables": len(original), "row_counts": restored}
    result = {"passed": True, "databases": databases}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"passed": True, "tables": {k: v["tables"] for k, v in databases.items()}}))


if __name__ == "__main__":
    main()
