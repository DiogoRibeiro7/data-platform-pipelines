"""Explicit local or Neon-development publication of an immutable Gold vintage."""

from __future__ import annotations

import argparse
import json
import os
import re
from collections.abc import Mapping
from pathlib import Path

from data_platform_pipelines.gdp_resilience.postgres import (
    TABLES,
    initialize_schema,
    load_gold,
    prepare_publication,
    publish,
    schema_sha256,
)


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Preview locally; require separate explicit DSNs for admin, writer and reader."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("operation", choices=("preview", "init-schema", "apply", "verify"))
    parser.add_argument("--target-id", required=True, help="Local or Neon development label")
    parser.add_argument("--sources", type=Path)
    parser.add_argument("--handoff-dir", type=Path)
    parser.add_argument("--silver-receipt", type=Path)
    parser.add_argument("--silver-root", type=Path, default=Path("../data/silver"))
    parser.add_argument("--gold-receipt", type=Path)
    parser.add_argument("--gold-root", type=Path, default=Path("../data/gold"))
    parser.add_argument("--vintage-sha256")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"(?:local|neon-dev)-[a-z0-9][a-z0-9-]{0,62}", args.target_id):
        parser.error("Use an explicit local-* or neon-dev-* target label.")

    plan = None
    if args.operation != "init-schema":
        if any(
            value is None
            for value in (
                args.sources,
                args.handoff_dir,
                args.silver_receipt,
                args.gold_receipt,
                args.vintage_sha256,
            )
        ):
            parser.error("Select all source inventories, receipts and the full vintage SHA-256.")
        try:
            plan = prepare_publication(
                args.sources,
                args.handoff_dir,
                args.silver_receipt,
                args.silver_root,
                args.gold_receipt,
                args.gold_root,
                args.vintage_sha256,
            )
        except (OSError, ValueError, TypeError, KeyError) as exc:
            parser.exit(2, f"Invalid Gold selection: {exc}\n")
        if args.operation == "preview":
            print(
                json.dumps(
                    {
                        "operation": "preview",
                        "target_id": args.target_id,
                        "vintage_sha256": plan.vintage,
                        "schema_sha256": schema_sha256(),
                        "tables": {name: spec.count for name, spec in TABLES.items()},
                        "gold_receipt_sha256": plan.receipt_sha256,
                        "database_connected": False,
                    },
                    indent=2,
                )
            )
            return

    settings = os.environ if environ is None else environ
    variable = {
        "init-schema": "DPL_GDP_POSTGRES_ADMIN_DSN",
        "apply": "DPL_GDP_POSTGRES_WRITER_DSN",
        "verify": "DPL_GDP_POSTGRES_READER_DSN",
    }[args.operation]
    dsn = settings.get(variable)
    if not dsn or not dsn.strip():
        parser.exit(2, f"Set the dedicated development-target {variable}.\n")
    try:
        # Validate and materialize the complete local plan before opening PostgreSQL.
        tables = load_gold(plan) if plan is not None else ()
        import psycopg

        with psycopg.connect(dsn, autocommit=False, connect_timeout=10) as connection:
            if args.operation == "init-schema":
                report = initialize_schema(connection)
            else:
                assert plan is not None
                report = publish(
                    connection,
                    plan,
                    tables,
                    target_id=args.target_id,
                    verify_only=args.operation == "verify",
                )
    except Exception:
        # A driver exception can include a connection string or database values.
        parser.exit(
            1, "GDP PostgreSQL operation failed; inspect schema and trusted local evidence.\n"
        )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
