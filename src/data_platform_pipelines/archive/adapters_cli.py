"""Research-data operations for the GDP and ONS models, registered into the archive CLI.

``models`` describes the static model definitions; ``archive-gdp`` and ``archive-ons`` adapt
verified GDP and ONS outputs into archive manifests. The archive CLI previews or publishes
those manifests exactly as it does for generic Silver tables.
"""

from __future__ import annotations

import argparse
from typing import Any

from data_platform_lakehouse.archive.catalogue import Candidate
from data_platform_lakehouse.archive.cli import register_archive_source, register_report

from data_platform_pipelines.archive.adapters import from_gdp, from_ons
from data_platform_pipelines.archive.definitions import describe_models
from data_platform_pipelines.gdp_resilience.deploy import Inputs


def models() -> dict[str, object]:
    """Advertise the supported model definitions; this is no proof of archived data."""
    return {"models": describe_models()}


def archive_gdp(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Adapt the exact GDP preparation receipt, workspace and vintage into the archive."""
    if not all(
        (
            args.sources,
            args.handoff_dir,
            args.work_root,
            args.prepared_receipt,
            args.vintage_sha256,
        )
    ):
        parser.error("Select the exact GDP preparation receipt, workspace and vintage.")
    return from_gdp(
        Inputs(args.sources, args.handoff_dir, args.work_root.resolve()),
        args.prepared_receipt,
        args.vintage_sha256,
    )


def archive_ons(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Adapt the exact ONS curation root and registry/source pins into the archive."""
    if not all((args.work_root, args.registry_commit, args.source_sha256)):
        parser.error("Select the exact ONS curation root and registry/source pins.")
    return from_ons(
        args.work_root.resolve(),
        args.registry_commit,
        args.source_sha256,
    )


def register() -> None:
    """Register ``models``, ``archive-gdp`` and ``archive-ons``, in that order (idempotent)."""
    register_report("models", models)
    register_archive_source("archive-gdp", archive_gdp)
    register_archive_source("archive-ons", archive_ons)


register()
