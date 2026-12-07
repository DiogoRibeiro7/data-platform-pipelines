"""Run the GDP resilience deployment in separately approved stages."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping
from pathlib import Path

from data_platform_pipelines.gdp_resilience.deploy import (
    DatabaseTarget,
    Inputs,
    StorageTarget,
    deploy_database,
    initialize_target,
    prepare_deployment,
    preview_sources,
    selected_publication,
)
from data_platform_pipelines.gdp_resilience.postgres import load_gold


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Preview without remote writes; require explicit preparation and publication."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "operation", choices=("plan", "prepare", "preview", "init-schema", "publish", "verify")
    )
    parser.add_argument("--sources", type=Path)
    parser.add_argument("--handoff-dir", type=Path)
    parser.add_argument("--work-root", type=Path)
    parser.add_argument("--backend", choices=("local", "r2"))
    parser.add_argument("--object-root", type=Path, help="Local development store only.")
    parser.add_argument("--r2-bucket")
    parser.add_argument("--r2-endpoint")
    parser.add_argument("--prepared-receipt", type=Path)
    parser.add_argument("--vintage-sha256")
    parser.add_argument("--target-id")
    parser.add_argument("--db-host")
    parser.add_argument("--db-name")
    parser.add_argument("--db-port", type=int, default=5432)
    args = parser.parse_args(argv)
    settings = os.environ if environ is None else environ
    try:
        if args.operation == "init-schema":
            if not all((args.target_id, args.db_host, args.db_name)):
                parser.error("Select the explicit target, database host and database name.")
            target = DatabaseTarget(args.target_id, args.db_host, args.db_name, args.db_port)
            result = initialize_target(target, settings)
        else:
            if not all((args.sources, args.handoff_dir, args.work_root)):
                parser.error("Select the source inventory, trusted handoffs and private work root.")
            inputs = Inputs(args.sources, args.handoff_dir, args.work_root.resolve())
            if args.operation in ("plan", "prepare"):
                if not args.backend:
                    parser.error("Select --backend local or --backend r2 explicitly.")
                if args.backend == "r2" and args.object_root is not None:
                    parser.error("--object-root is for the local backend only.")
                storage = StorageTarget(
                    args.backend,
                    args.object_root or inputs.root / "object-store",
                    args.r2_bucket,
                    args.r2_endpoint,
                )
                if args.operation == "plan":
                    result = preview_sources(inputs, storage)
                else:
                    result = prepare_deployment(inputs, storage, settings)
            else:
                if args.prepared_receipt is None or not args.vintage_sha256:
                    parser.error("Select the exact preparation receipt and full vintage SHA-256.")
                if args.operation == "preview":
                    plan, receipt = selected_publication(
                        inputs, args.prepared_receipt, args.vintage_sha256
                    )
                    tables = load_gold(plan)
                    actual = {
                        item.artifact.spec.name: {
                            "rows": len(item.rows),
                            "parquet_sha256": item.artifact.sha256,
                            "content_sha256": item.content_sha256,
                        }
                        for item in tables
                    }
                    if actual != receipt["tables"]:
                        raise ValueError("Preparation differs from Gold evidence.")
                    result = {
                        "operation": "preview",
                        "writes": False,
                        "vintage_sha256": plan.vintage,
                        "gold_receipt_sha256": plan.receipt_sha256,
                        "tables": actual,
                    }
                else:
                    if not all((args.target_id, args.db_host, args.db_name)):
                        parser.error("Select the explicit target, database host and database name.")
                    target = DatabaseTarget(
                        args.target_id, args.db_host, args.db_name, args.db_port
                    )
                    result = deploy_database(
                        inputs,
                        args.prepared_receipt,
                        args.vintage_sha256,
                        target,
                        settings,
                        verify_only=args.operation == "verify",
                    )
    except Exception:
        # Remote and local driver failures can contain credential-bearing values.
        # A failed verification after publication is not proof of rollback.
        parser.exit(
            1,
            "GDP deployment stage incomplete. Inspect private receipts and target settings; "
            "verify the exact vintage before retrying a possible committed publication.\n",
        )
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
