"""Command line: `databridge check` and `databridge run`."""
import argparse
import sys

import duckdb
import psycopg2

from databridge.config import get_settings
from databridge.engine import BalanceError, load_checked_mapping, run
from databridge.mapping import MappingError
from databridge.source import open_snapshot


def check() -> None:
    settings = get_settings()
    with open_snapshot(settings.postgres_dsn, settings.postgres_schema) as snapshot:
        mapping, _ = load_checked_mapping(settings, snapshot)
    columns = sum(len(t.columns) for t in mapping.targets)
    print(f"{settings.mapping_path}: {len(mapping.targets)} targets and {columns} columns, no problems")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="databridge", description="Migrate PostgreSQL to DuckDB as an Excel mapping sheet describes.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="check the mapping sheet against the source, without moving data")
    runner = commands.add_parser("run", help="check the sheet, then load what changed")
    runner.add_argument("--full", action="store_true", help="read every source row again")
    args = parser.parse_args(argv)
    try:
        if args.command == "check":
            check()
            return 0
        result = run(full=args.full)
        print("nothing had changed" if not result.changed else f"{result.changed:,} rows changed")
        if result.rejected:
            print(f"{result.rejected:,} rows were rejected. The reasons are in the table rejected_rows.")
        return 0
    except MappingError as error:
        print(f"The mapping sheet has {len(error.problems)} problem(s). No data was changed.", file=sys.stderr)
        for problem in error.problems:
            print(f"  {problem}", file=sys.stderr)
        return 1
    except BalanceError as error:
        print(f"Source and target do not balance, so nothing was saved.\n  {error}", file=sys.stderr)
        return 1
    except (FileNotFoundError, psycopg2.Error, duckdb.Error) as error:
        print(f"databridge: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
