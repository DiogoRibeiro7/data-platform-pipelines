"""Serve one exact accepted GDP Gold vintage on numeric IPv4 loopback."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from data_platform_pipelines.gdp_resilience.postgres import load_gold, prepare_publication
from data_platform_pipelines.gdp_resilience.reader import GDPReader


def main(argv: list[str] | None = None) -> None:
    """Use only the dedicated reader DSN, and validate local evidence before serving."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--target-id", required=True)
    parser.add_argument("--production", action="store_true")
    parser.add_argument("--db-host")
    parser.add_argument("--db-name")
    parser.add_argument("--vintage-sha256", required=True)
    parser.add_argument("--sources", type=Path, required=True)
    parser.add_argument("--handoff-dir", type=Path, required=True)
    parser.add_argument("--silver-receipt", type=Path, required=True)
    parser.add_argument("--silver-root", type=Path, default=Path("../data/silver"))
    parser.add_argument("--gold-receipt", type=Path, required=True)
    parser.add_argument("--gold-root", type=Path, default=Path("../data/gold"))
    parser.add_argument("--port", type=int, default=8001)
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("Port must be between 1 and 65535.")
    if args.production:
        if not args.db_host or not args.db_name:
            parser.error("Select the reviewed production host and database.")
    elif args.db_host is not None or args.db_name is not None:
        parser.error("Explicit production host and database require --production.")
    try:
        if args.production:
            from data_platform_pipelines.gdp_resilience.deploy import DatabaseTarget

            host = args.db_host
            database = args.db_name
            assert isinstance(host, str) and isinstance(database, str)
            target = DatabaseTarget(args.target_id, host, database, production=True)
            dsn = target.dsn(os.environ, "READER")
        else:
            development_dsn = os.environ.get("DPL_GDP_POSTGRES_READER_DSN")
            if not development_dsn or not development_dsn.strip():
                parser.error("Set the dedicated DPL_GDP_POSTGRES_READER_DSN.")
            dsn = development_dsn
        # Keep optional FastAPI and DuckDB imports out of the unified CLI's base import.
        # FastAPI is imported here too: the lab's reader_api imports it at import time, this one
        # in create_app, and a missing serving extra must still be refused before serving.
        import fastapi  # noqa: F401
        import uvicorn

        from data_platform_pipelines.gdp_resilience.reader_api import create_app

        plan = prepare_publication(
            args.sources,
            args.handoff_dir,
            args.silver_receipt,
            args.silver_root,
            args.gold_receipt,
            args.gold_root,
            args.vintage_sha256,
        )
        reader = GDPReader(
            plan, load_gold(plan), dsn=dsn, target_id=args.target_id, production=args.production
        )
    except ModuleNotFoundError:
        parser.exit(2, "Install the serving extra: poetry install --extras serving\n")
    except Exception:
        parser.exit(1, "Cannot validate the selected local Gold vintage or reader settings.\n")
    # No public binding, forwarding headers, reload or implicit deployment.
    uvicorn.run(create_app(reader), host="127.0.0.1", port=args.port, proxy_headers=False)


if __name__ == "__main__":
    main()
