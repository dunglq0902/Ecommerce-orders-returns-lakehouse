"""Upgrade the versioned PostgreSQL control schema inside the migration transaction."""

import re

from shoplake.errors import LakehouseError
from shoplake.hashing import sha256_bytes

# Pin both sides of the cutover. Never mark an edited script as already applied.
# Each pair is the SHA-256 of the legacy and current SQL after newline normalization.
_CUTOVER = {
    "V001__shoplake_control.sql": (
        "914f2b7ce5ceeafa27552d2aed4f7542153dec975dcc5d4ff8dce3b40ae3c773",
        "aa9e703724629789a99e21cb247c47e62ad9928dc31a8bdf0c73843027ba14e7",
    ),
    "V002__shoplake_runs.sql": (
        "a00c8d1cacada3199410076ee1ff9f83915da849afa3b8a18c50c79d8143a7bf",
        "537b1c631cf03490fc66b5fcf771ca03fd8adf7a77d8380dd1b49fa0b597ce7d",
    ),
    "V003__shoplake_dataset_scope.sql": (
        "fc2b136a21f3afc3881566b77c6fbebb0188f490c8634339cdd9698fbd8ea071",
        "d9ae356259f85a14f77e8e49ccd282dfc4de228e8db15bd56e9afe2988555ab0",
    ),
}


def _upgrade_legacy(database, scripts, checksums):
    history = database.execute(
        "SELECT version, checksum FROM public.shoplake_v2_schema_migrations ORDER BY version"
    ).fetchall()
    names = list(_CUTOVER)[:len(history)]
    if not names or len(names) != len(history) or names != list(scripts)[:len(history)]:
        raise LakehouseError("Unknown or incomplete shoplake_v2 migration history")
    for name, row in zip(names, history):
        if (row["version"] != name.replace("__shoplake_", "__shoplake_v2_")
                or (row["checksum"], checksums[name]) != _CUTOVER[name]):
            raise LakehouseError(f"Unrecognized shoplake_v2 migration or changed target SQL for {name}")

    # Rename in place to preserve object identity, dependencies, privileges and data.
    database.execute("ALTER SCHEMA shoplake_v2 RENAME TO shoplake")
    database.execute("ALTER TABLE public.shoplake_v2_schema_migrations RENAME TO shoplake_schema_migrations")
    # V004 replaces both old prefix constraints. On a V002-only upgrade,
    # V003 must also allow the old prefix while backfilling the dataset scope.
    if "V004__legacy_schema_prefix.sql" not in scripts:
        raise LakehouseError("Legacy upgrade requires the prefix compatibility migration")
    scope = "V003__shoplake_dataset_scope.sql"
    if len(names) == 2:
        if checksums.get(scope) != _CUTOVER[scope][1]:
            raise LakehouseError("Unrecognized dataset scope migration")
        scripts[scope] = scripts[scope].replace(
            "^[a-z][a-z0-9_]{0,39}$", "^v2_[a-z0-9][a-z0-9_]{0,39}$"
        )

    # PostgreSQL renames references in views and triggers, but PL/pgSQL bodies
    # contain literal schema names. Reuse only the functions from the pinned SQL.
    for name, row in zip(names, history):
        for definition in re.findall(r"^CREATE FUNCTION shoplake\..*?^\$\$;", scripts[name], re.M | re.S):
            database.execute(definition.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1))
        database.execute("""UPDATE public.shoplake_schema_migrations
            SET version = %s, checksum = %s WHERE version = %s""", (name, checksums[name], row["version"]))
    return names


def prepare_control_schema(database, scripts, checksums):
    """Serialize both runners and return the verified prefix of applied migrations."""
    database.execute("SELECT pg_advisory_xact_lock(hashtextextended('shoplake-v2-schema', 0))")
    database.execute("SELECT pg_advisory_xact_lock(hashtextextended('shoplake-schema', 0))")
    state = database.execute("""SELECT
        to_regnamespace('shoplake_v2') IS NOT NULL AS legacy,
        to_regclass('public.shoplake_v2_schema_migrations') IS NOT NULL AS legacy_history,
        to_regnamespace('shoplake') IS NOT NULL AS canonical,
        to_regclass('public.shoplake_schema_migrations') IS NOT NULL AS canonical_history""").fetchone()
    if state["legacy"] and state["canonical"]:
        raise LakehouseError("Both shoplake_v2 and shoplake exist. Reconcile the two schemas before migrating.")
    if state["legacy"] != state["legacy_history"] or state["canonical"] != state["canonical_history"]:
        raise LakehouseError("ShopLake schema and migration history disagree. Verify the database before migrating.")
    if state["legacy"]:
        return _upgrade_legacy(database, scripts, checksums)
    if not state["canonical"]:
        database.execute("""CREATE TABLE public.shoplake_schema_migrations (
            version text PRIMARY KEY, checksum text NOT NULL
        )""")
        return []

    history = database.execute(
        "SELECT version, checksum FROM public.shoplake_schema_migrations ORDER BY version"
    ).fetchall()
    names = [row["version"] for row in history]
    if not names or names != list(scripts)[:len(history)]:
        raise LakehouseError("Unknown or incomplete shoplake migration history")
    for row in history:
        if row["checksum"] != checksums[row["version"]]:
            raise LakehouseError(f"Applied migration has changed: {row['version']}")
    return names


def migrate(database, directory):
    scripts = {path.name: path.read_text(encoding="utf-8") for path in sorted(directory.glob("V*.sql"))}
    if not scripts:
        raise LakehouseError("No migration SQL files found")
    with database.transaction():
        checksums = {name: sha256_bytes(contents.encode("utf-8")) for name, contents in scripts.items()}
        applied = prepare_control_schema(database, scripts, checksums)
        for name, contents in scripts.items():
            if name in applied:
                continue
            database.execute(contents, prepare=False)
            database.execute("INSERT INTO public.shoplake_schema_migrations VALUES (%s, %s)", (name, checksums[name]))
