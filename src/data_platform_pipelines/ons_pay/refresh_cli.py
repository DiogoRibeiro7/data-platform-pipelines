"""Pinned checkout or HTTPS ONS pay refresh/backfill and SLA preflight CLI."""

from __future__ import annotations

import json
from pathlib import Path

from data_platform_connectors.object_storage.local import BlobStore, LocalBlobStore
from data_platform_connectors.object_storage.selection import (
    StorageConfigurationError,
    add_s3_arguments,
    s3_from_arguments,
)
from data_platform_core.arguments import ArgumentError, SafeParser

from data_platform_pipelines.ons_pay.curation import DATASET_ID
from data_platform_pipelines.ons_pay.job_preparation import (
    RefreshJobWriteError,
    prepare_refresh_job,
    save_refresh_job,
)
from data_platform_pipelines.ons_pay.refresh import (
    RefreshBusyError,
    RefreshError,
    RefreshInput,
    RefreshResult,
    RefreshSource,
    RemoteRefreshSource,
    plan_ons_pay_refresh,
    refresh_ons_pay,
)
from data_platform_pipelines.ons_pay.refresh_job import RefreshJobError, load_refresh_job
from data_platform_pipelines.registry.fetch import RegistryFetchOptions


def main(argv: list[str] | None = None) -> None:
    parser = SafeParser(
        prog="data-platform-lab ons-pay-refresh",
        description="Verify, ingest and curate pinned ONS pay vintages, or stop after raw loading.",
        allow_abbrev=False,
    )
    source_mode = parser.add_mutually_exclusive_group(required=True)
    source_mode.add_argument(
        "--source",
        nargs=2,
        metavar=("HANDOFF_JSON", "PINNED_CHECKOUT"),
        type=Path,
        action="append",
        help="Repeat for historical snapshots, in intended backfill order.",
    )
    source_mode.add_argument(
        "--fetch-source",
        nargs=2,
        metavar=("HANDOFF_JSON", "REGISTRY_COMMIT"),
        action="append",
        help="Explicitly fetch a pinned ONS registry snapshot; repeat in backfill order.",
    )
    source_mode.add_argument(
        "--job", type=Path, help="Run a saved JSON refresh job; only --dry-run may accompany it."
    )
    parser.add_argument(
        "--save-job",
        type=Path,
        help="Save a new pinned job without running it; add --dry-run to preview without writes.",
    )
    parser.add_argument(
        "--timeout-seconds", type=float, help="Fetch socket timeout, at most 300 (default: 30)"
    )
    parser.add_argument(
        "--max-attempts", type=int, help="Fetch attempts per object, 1-5 (default: 1; no retries)"
    )
    parser.add_argument(
        "--retry-delay-seconds",
        type=float,
        help="Initial fetch retry delay, at most 30 (default: 1)",
    )
    parser.add_argument(
        "--max-object-bytes", type=int, help="Fetch budget per object (default: 16777216)"
    )
    parser.add_argument(
        "--max-source-bytes", type=int, help="Fetch budget per handoff (default: 67108864)"
    )
    parser.add_argument(
        "--reuse-verified",
        action="store_true",
        default=None,
        help="Verify existing raw objects and fetch only missing ones (requires --fetch-source).",
    )
    parser.add_argument("--object-root", type=Path, help="Default: ../data/object-store")
    add_s3_arguments(parser)
    parser.add_argument("--output-root", type=Path, help="Default: ../data")
    parser.add_argument(
        "--max-source-age-days",
        type=int,
        default=None,
        help="Optional retrieval-age SLA; omit for intentionally historical backfills.",
    )
    parser.add_argument(
        "--load-only",
        action="store_true",
        default=None,
        help="Stop after verified raw loading and write a separate load audit.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Read-only manifest/freshness preflight; no source reads, network access or writes.",
    )
    try:
        args = parser.parse_args(argv)
        sources: list[RefreshInput]
        job_sha256 = None
        object_store = None
        object_root: Path | None = (
            args.object_root if args.object_root is not None else Path("../data/object-store")
        )
        output_root = args.output_root if args.output_root is not None else Path("../data")
        max_source_age_days = args.max_source_age_days
        load_only = args.load_only is True
        fetch_settings = (
            args.timeout_seconds,
            args.max_object_bytes,
            args.max_source_bytes,
            args.max_attempts,
            args.retry_delay_seconds,
            args.reuse_verified,
        )
        if args.job is not None:
            if any(
                value is not None
                for value in (
                    *fetch_settings,
                    args.object_root,
                    args.output_root,
                    args.max_source_age_days,
                    args.load_only,
                    args.save_job,
                    args.backend,
                    args.bucket,
                    args.endpoint_url,
                    args.region,
                    args.key_prefix,
                )
            ):
                raise ArgumentError("Saved job settings cannot be overridden; edit the job file.")
            job = load_refresh_job(args.job)
            sources = list(job.sources)
            object_root, output_root = job.object_root, job.output_root
            max_source_age_days, job_sha256 = job.max_source_age_days, job.sha256
            load_only = job.load_only
            object_store = job.object_store
        elif args.fetch_source:
            sources = [
                RemoteRefreshSource(
                    Path(manifest),
                    RegistryFetchOptions(
                        repository="DiogoRibeiro7/data",
                        commit=commit,
                        dataset_id=DATASET_ID,
                        timeout_seconds=args.timeout_seconds
                        if args.timeout_seconds is not None
                        else 30,
                        max_attempts=args.max_attempts if args.max_attempts is not None else 1,
                        retry_delay_seconds=args.retry_delay_seconds
                        if args.retry_delay_seconds is not None
                        else 1,
                        max_object_bytes=args.max_object_bytes
                        if args.max_object_bytes is not None
                        else 16 * 1024 * 1024,
                        max_total_bytes=args.max_source_bytes
                        if args.max_source_bytes is not None
                        else 64 * 1024 * 1024,
                        reuse_verified=args.reuse_verified is True,
                    ),
                )
                for manifest, commit in args.fetch_source
            ]
        else:
            if any(value is not None for value in fetch_settings):
                raise ArgumentError("Fetch limits require --fetch-source.")
            sources = [RefreshSource(manifest, checkout) for manifest, checkout in args.source]
        if args.job is None:
            object_store = s3_from_arguments(args)
            if object_store is not None:
                object_root = None
        for destination in (object_root, output_root):
            if destination is None:
                continue
            if any(
                destination.resolve().is_relative_to(source.registry_root.resolve())
                for source in sources
                if isinstance(source, RefreshSource)
            ):
                parser.error("object and output roots must remain outside canonical Git checkouts")
    except (ArgumentError, RefreshJobError, StorageConfigurationError) as exc:
        parser.exit(2, f"{exc}\n")

    if args.save_job is not None:
        try:
            prepared = prepare_refresh_job(
                path=args.save_job,
                sources=sources,
                object_root=object_root.expanduser() if object_root is not None else None,
                object_store=object_store,
                output_root=output_root,
                max_source_age_days=max_source_age_days,
                load_only=load_only,
            )
            if not args.dry_run:
                save_refresh_job(prepared)
        except RefreshJobWriteError as exc:
            parser.exit(1, f"{exc}\n")
        except RefreshJobError as exc:
            parser.exit(2, f"{exc}\n")
        print(
            json.dumps(
                {
                    "status": "planned" if args.dry_run else "saved",
                    "writes": not args.dry_run,
                    "job_path": str(prepared.path),
                    "job_sha256": prepared.sha256,
                    "job": json.loads(prepared.content),
                },
                indent=2,
            )
        )
        return

    if args.dry_run:
        try:
            plan = plan_ons_pay_refresh(sources, max_source_age_days=max_source_age_days)
        except RefreshError as exc:
            parser.exit(2, f"refresh preflight failed: {exc}\n")
        print(
            json.dumps(
                {
                    "status": "planned",
                    "writes": False,
                    **({"load_only": True} if load_only else {}),
                    "max_source_age_days": max_source_age_days,
                    **(
                        {
                            **({"job_sha256": job_sha256} if job_sha256 is not None else {}),
                            **(
                                {"object_store": object_store.to_dict()}
                                if object_store is not None
                                else {"object_root": str(object_root)}
                            ),
                            "output_root": str(output_root),
                        }
                        if job_sha256 is not None or object_store is not None
                        else {}
                    ),
                    "vintages": [
                        {
                            "registry_commit": item.registry_commit,
                            "source_sha256": item.source_sha256,
                            "retrieved_at": item.retrieved_at,
                            "source_age_days": item.age_days,
                            "manifest_path": str(item.source.manifest_path),
                            "manifest_sha256": item.manifest_sha256,
                            "source_transport": "https"
                            if isinstance(item.source, RemoteRefreshSource)
                            else "checkout",
                            **(
                                {
                                    "max_attempts": item.source.fetch_options.max_attempts,
                                    "retry_delay_seconds": (
                                        item.source.fetch_options.retry_delay_seconds
                                    ),
                                    **(
                                        {"reuse_verified": True}
                                        if item.source.fetch_options.reuse_verified
                                        else {}
                                    ),
                                }
                                if isinstance(item.source, RemoteRefreshSource)
                                else {}
                            ),
                        }
                        for item in plan
                    ],
                },
                indent=2,
            )
        )
        return

    try:
        store: BlobStore
        if object_store is not None:
            store = object_store.open()
        else:
            assert object_root is not None
            store = LocalBlobStore(object_root)
        result = refresh_ons_pay(
            sources=sources,
            store=store,
            output_root=output_root,
            max_source_age_days=max_source_age_days,
            job_sha256=job_sha256,
            load_only=load_only,
        )
    except RefreshBusyError as exc:
        parser.exit(3, f"{exc}\n")
    except RefreshError as exc:
        parser.exit(1, f"{exc}\n")
    except Exception:
        parser.exit(1, "Unable to access ONS refresh storage.\n")
    print(
        json.dumps(
            {
                "status": "success",
                "run_id": result.run_id,
                "vintages_completed": len(result.sources),
                "objects_published": sum(item.objects_published for item in result.sources),
                "objects_reused": sum(item.objects_reused for item in result.sources),
                **(
                    {
                        "parquet_published": sum(item.parquet_published for item in result.sources),
                        "parquet_reused": sum(item.parquet_reused for item in result.sources),
                    }
                    if isinstance(result, RefreshResult)
                    else {"load_only": True}
                ),
                "receipt_path": str(result.receipt_path),
                **({"job_sha256": job_sha256} if job_sha256 is not None else {}),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
