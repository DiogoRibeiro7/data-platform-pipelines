"""Plan, publish or verify an explicitly reviewed central research refresh job."""

from __future__ import annotations

import argparse
import os
from collections.abc import Mapping
from functools import cache
from pathlib import Path

from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError
from data_platform_lakehouse.archive.catalogue import ResearchDataError, canonical
from data_platform_lakehouse.archive.cli import _store
from data_platform_lakehouse.raw.cli import open_registry_mirror
from data_platform_lakehouse.raw.mirror import RawMirror, RawResolver

from data_platform_pipelines.research_refresh.refresh import read_job, refresh, verify_refresh


def _overlap(first: Path, second: Path) -> bool:
    a, b = first.expanduser().resolve(), second.expanduser().resolve()
    return a.is_relative_to(b) or b.is_relative_to(a)


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Keep planning inert and mirror credentials distinct from archive credentials."""
    parser = argparse.ArgumentParser(prog="data-platform-lab research-refresh", allow_abbrev=False)
    parser.add_argument("operation", choices=("plan", "apply", "verify"))
    parser.add_argument("--job", type=Path, required=True)
    parser.add_argument("--archive-backend", choices=("local", "r2"))
    parser.add_argument("--archive-root", type=Path)
    parser.add_argument("--work-root", type=Path)
    parser.add_argument("--raw-backend", choices=("offline", "r2"), default="offline")
    parser.add_argument("--cache-root", type=Path, default=Path.home() / ".cache/dpl/raw")
    args = parser.parse_args(argv)
    settings = os.environ if environ is None else environ
    root = default_root(environ)
    if args.operation != "plan" and not args.archive_backend:
        parser.error("Select an explicit archive backend.")
    if args.operation == "apply" and args.work_root is None:
        parser.error("Select a private refresh scratch directory.")
    if args.archive_backend == "local" and args.archive_root is None:
        parser.error("Select a local archive root.")
    if args.archive_root is not None and args.archive_backend != "local":
        parser.error("--archive-root requires the local archive backend.")
    try:
        job = read_job(args.job)
        if args.operation == "plan":
            result = {**job.describe(), "status": "planned", "writes": False}
        else:
            if args.archive_root is not None:
                if _overlap(args.archive_root, args.cache_root):
                    raise ResearchDataError("Archive overlaps the raw cache.")
                if args.work_root is not None and _overlap(args.archive_root, args.work_root):
                    raise ResearchDataError("Archive overlaps refresh scratch space.")
            if args.operation == "apply":
                work_root = args.work_root
                assert isinstance(work_root, Path)
                if _overlap(work_root, args.cache_root):
                    raise ResearchDataError("Refresh scratch space overlaps the raw cache.")
            target = argparse.Namespace(
                backend=args.archive_backend,
                archive_root=args.archive_root,
                r2_bucket=None,
                r2_endpoint=None,
            )
            # Archive and mirror use separate roles and key pairs; ambient AWS_* credentials
            # are never inherited here, while legacy DPL_S3_* archive locations still work.
            archive = _store(
                target,
                settings,
                write=args.operation == "apply",
                root=root,
                allow_legacy_credentials=False,
            )
            assert archive is not None
            if args.operation == "verify":
                result = verify_refresh(job, archive)
            else:

                @cache
                def open_mirror() -> RawMirror:
                    return open_registry_mirror(
                        None, None, settings, root=root, allow_legacy_credentials=False
                    )

                resolver = RawResolver(
                    args.cache_root,
                    mirror_factory=open_mirror if args.raw_backend == "r2" else None,
                )
                scratch = args.work_root
                assert isinstance(scratch, Path)
                result = refresh(job, resolver, archive, scratch)
    except ConfigurationError as error:
        parser.exit(2, error.summary())
    except Exception:
        parser.exit(
            1, "Research refresh failed; inspect reviewed inputs, archive and mirror access.\n"
        )
    print(canonical(result).decode("utf-8"), end="")


if __name__ == "__main__":
    main()
