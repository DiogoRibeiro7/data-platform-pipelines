"""Preview or explicitly materialize the receipt-bound GDP resilience Gold tables."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from data_platform_pipelines.gdp_resilience.gold import MODELS, materialize_gold, prepare_gold


def main(argv: list[str] | None = None) -> None:
    """No database connection or output write is made during metadata preview."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--sources", type=Path, required=True)
    parser.add_argument("--handoff-dir", type=Path, required=True)
    parser.add_argument("--silver-receipt", type=Path, required=True)
    parser.add_argument("--silver-root", type=Path, default=Path("../data/silver"))
    parser.add_argument("--output-root", type=Path, default=Path("../data"))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        plan = prepare_gold(args.sources, args.handoff_dir, args.silver_receipt, args.silver_root)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(json.dumps({"error": {"code": "invalid_gold_inputs", "message": str(exc)}}))
        raise SystemExit(2) from None
    if not args.apply:
        print(
            json.dumps(
                {
                    "operation": "gdp_resilience_gold_plan",
                    "vintage_sha256": plan.vintage_sha256,
                    "silver_run_id": plan.silver_run_id,
                    "inputs": [
                        {"table": item.table, "sha256": item.sha256, "rows": item.rows}
                        for item in plan.inputs
                    ],
                    "planned_tables": {table: spec[2] for table, spec in MODELS.items()},
                },
                indent=2,
            )
        )
        return
    try:
        result = materialize_gold(plan, args.output_root)
    except Exception as exc:
        # All paths and queries are local; no cloud/database credentials are used.
        print(json.dumps({"error": {"code": "gold_error", "message": str(exc)}}))
        raise SystemExit(1) from None
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
