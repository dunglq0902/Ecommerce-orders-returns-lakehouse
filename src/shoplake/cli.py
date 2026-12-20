"""Drive a checkpointed dbt run from the PostgreSQL control plane."""

import argparse
import os
from pathlib import Path
from uuid import UUID


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", default=os.environ.get("SHOPLAKE_ENV_FILE"))
    commands = parser.add_subparsers(dest="command", required=True)
    migration = commands.add_parser("migrate")
    migration.add_argument("--directory", type=Path, default=Path("infra/postgres/migrations"))
    init = commands.add_parser("init-dataset")
    init.add_argument("--dataset", required=True)
    init.add_argument("--snapshot-id", required=True)
    init.add_argument("--high-watermark", type=int, required=True)
    init.add_argument("--snapshot-rows", type=int, required=True)
    transform = commands.add_parser("transform")
    cycle = commands.add_parser("cycle")
    for command in (transform, cycle):
        command.add_argument("--dataset", required=True)
        command.add_argument("--run-key", required=True)
        command.add_argument("--project", type=Path, default=Path("dbt"))
        command.add_argument("--dbt", default="dbt")
        command.add_argument("--checkpoint-window", type=int, default=25_000,
                             help="Target CDC window size (1 through 250000), preserving transaction boundaries")
    cycle.add_argument("--landing-prefix", required=True)
    cycle.add_argument("--jar", type=Path, default=Path("/app/shoplake.jar"))
    cycle.add_argument("--batch-limit", type=int, default=2, choices=range(1, 17))
    cycle.add_argument("--group-limit", type=int, default=1, help="Maximum ingestion groups before applying the checkpoint")
    cycle.add_argument("--ack-dir", type=Path)
    maintenance = commands.add_parser("maintenance")
    maintenance.add_argument("--dataset", required=True)
    maintenance.add_argument("--compact", action="store_true")
    maintenance.add_argument("--expire-after-days", type=int, choices=range(14, 366), metavar="DAYS")
    maintenance.add_argument("--metrics", action="store_true")
    restore = commands.add_parser("restore-landing", help="Stage confirmed Raw batches into an isolated replay prefix")
    restore.add_argument("--dataset", required=True)
    restore.add_argument("--destination", required=True)
    clear = commands.add_parser("clear-stopped-writer", help="Release ownership after the old job and all its queries have terminated")
    clear.add_argument("--owner-token", type=UUID, required=True)
    args = parser.parse_args(argv)
    if args.command in {"cycle", "transform"} and not 1 <= args.checkpoint_window <= 250_000:
        parser.error("--checkpoint-window must be between 1 and 250000")
    if args.command == "cycle" and args.group_limit < 1:
        parser.error("--group-limit must be positive")
    return args
