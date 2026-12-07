"""Preview and explicitly materialize the receipt-bound GDP resilience Silver model."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from data_platform_pipelines.gdp_resilience.bronze import _store
from data_platform_pipelines.gdp_resilience.silver import curate_silver, prepare_silver


def main(argv: list[str] | None = None) -> None:
    """Validate all Bronze metadata before reading storage or writing Parquet."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--sources", type=Path, required=True)
    parser.add_argument("--handoff-dir", type=Path, required=True)
    parser.add_argument("--bronze-summary", type=Path, required=True)
    parser.add_argument("--receipt-dir", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=Path("../data/object-store"))
    parser.add_argument("--output-root", type=Path, default=Path("../data"))
    parser.add_argument("--backend", choices=("local", "s3"), default="local")
    parser.add_argument("--bucket")
    parser.add_argument("--endpoint-url")
    parser.add_argument("--region")
    parser.add_argument("--key-prefix", default="research/raw")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        prepared = prepare_silver(
            args.sources, args.handoff_dir, args.bronze_summary, args.receipt_dir
        )
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(json.dumps({"error": {"code": "invalid_silver_inputs", "message": str(exc)}}))
        raise SystemExit(2) from None
    if not args.apply:
        print(
            json.dumps(
                {
                    "operation": "gdp_resilience_silver_plan",
                    "backend": args.backend,
                    "datasets": [
                        {
                            "dataset_id": source.plan.dataset_id,
                            "registry_commit": source.plan.commit,
                            "manifest_sha256": source.manifest_sha256,
                            "bronze_run_id": source.run_id,
                            "objects": len(source.plan.objects),
                        }
                        for source in prepared
                    ],
                },
                indent=2,
            )
        )
        return

    if args.backend == "local" and not args.root.is_dir():
        parser.error("The local Bronze object store must already exist.")
    try:
        result = curate_silver(prepared, _store(args), args.output_root)
    except Exception:
        # Remote storage errors may include credentials, so do not print their
        # details. The typed Python API retains specific validation exceptions.
        print(json.dumps({"error": {"code": "silver_error", "message": "Curation incomplete."}}))
        raise SystemExit(1) from None
    print(
        json.dumps(
            {
                "operation": "gdp_resilience_silver",
                "outputs": [
                    {
                        "dataset_id": item.dataset_id,
                        "table": item.table,
                        "path": str(item.path),
                        "rows": item.rows,
                        "sha256": item.sha256,
                        "status": "reused" if item.reused else "published",
                    }
                    for item in result.outputs
                ],
                "receipt_path": str(result.receipt_path),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
