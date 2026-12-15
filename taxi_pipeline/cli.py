"""Command line entry points shared by developers, CI, and Airflow."""

import argparse
import logging
from pathlib import Path

import duckdb

from .fixtures import DEMO_MONTHS, write_fixture
from .ingestion import fetch, parse_month
from .reporting import report
from .warehouse import load


def audit(data_dir: Path) -> None:
    with duckdb.connect(str(data_dir / "taxi.duckdb"), read_only=True) as conn:
        conn.sql("""
            select source_month, input_rows, accepted_rows, rejected_rows
            from load_audit order by source_month
        """).show()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--project-dir", type=Path, default=Path.cwd())
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("fetch", "fixture", "load", "run"):
        cmd = commands.add_parser(name)
        cmd.add_argument("--month", type=parse_month, required=True)
        if name in {"fetch", "run"}:
            cmd.add_argument("--refresh", action="store_true", help="Fetch the latest source files.")
    commands.add_parser("report", help="Run dbt checks and generate dashboard and CSV.")
    commands.add_parser("demo", help="Run the December–January–December fixture sequence.")
    commands.add_parser("audit", help="Show the warehouse audit counts.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    data_dir = args.data_dir.resolve()
    project_dir = args.project_dir.resolve()
    if args.command in {"fetch", "run"}:
        fetch(data_dir, args.month, refresh=args.refresh)
    if args.command == "fixture":
        write_fixture(data_dir, args.month)
    if args.command in {"load", "run"}:
        load(data_dir, args.month)
    if args.command == "demo":
        december, january = DEMO_MONTHS
        for month in (december, january, december):
            write_fixture(data_dir, month)
            load(data_dir, month)
        audit(data_dir)
    if args.command in {"report", "run", "demo"}:
        report(data_dir, project_dir)
    if args.command == "audit":
        audit(data_dir)
