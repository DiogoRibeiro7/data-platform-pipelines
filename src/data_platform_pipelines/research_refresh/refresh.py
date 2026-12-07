"""Run one reviewed research refresh job with immutable archive acceptance evidence."""

from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, cast

from data_platform_connectors.object_storage.local import BlobStore
from data_platform_lakehouse.archive.catalogue import (
    MAX_MANIFEST,
    ResearchDataError,
    TableEntry,
    _artifact_key,
    _catalog_key,
    _immutable_put,
    _read,
    canonical,
    hash_value,
    parse_manifest,
    publish_catalogue,
    read_file,
    sha256,
)
from data_platform_lakehouse.archive.generic import _catalog_attribution, from_generic
from data_platform_lakehouse.curation.generic import Plan, curate, read_plan
from data_platform_lakehouse.raw.inventory import read_inventory
from data_platform_lakehouse.raw.mirror import RawResolver

REFRESH_PREFIX = "refresh/v1"
_MAX_INPUT = 16 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class RefreshJob:
    """A pinned configuration and its independently validated local input documents."""

    identity: str
    inventory_manifest: Path
    registry_catalog: Path
    recipe: Path
    plan: Plan

    @property
    def key(self) -> str:
        """Unique archive acceptance key for this exact reviewed job."""
        return f"{REFRESH_PREFIX}/{self.identity}.json"

    def describe(self) -> dict[str, object]:
        """Report the selected pins without opening storage or creating files."""
        inventory = self.plan.inventory
        pins = {
            source.pin.sha256: source.pin.size_bytes
            for table in self.plan.tables
            for source in table.sources
        }
        return {
            "job_sha256": self.identity,
            "registry_commit": inventory.commit,
            "inventory_sha256": inventory.manifest_sha256,
            "registry_catalog_sha256": inventory.catalog_sha256,
            "recipe_sha256": self.plan.recipe_sha256,
            "selected_objects": len(pins),
            "selected_bytes": sum(pins.values()),
            "tables": [table.dataset_id for table in self.plan.tables],
        }


def _mapping(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ResearchDataError("Expected a research refresh JSON object.")
    return cast(dict[str, Any], value)


def _input(root: Path, value: object) -> Path:
    item = _mapping(value)
    relative = item.get("path")
    if set(item) != {"path", "sha256"} or not isinstance(relative, str):
        raise ResearchDataError("Expected a pinned refresh input document.")
    parts = relative.split("/")
    if any(part in {"", ".", ".."} or "\\" in part or ":" in part for part in parts):
        raise ResearchDataError("Refresh inputs must be job-relative paths.")
    path = root / PurePosixPath(relative)
    if not path.resolve().is_relative_to(root):
        raise ResearchDataError("Refresh input escapes its job directory.")
    if sha256(read_file(path, _MAX_INPUT)) != hash_value(item["sha256"]):
        raise ResearchDataError("Refresh input differs from its reviewed digest.")
    return path


def read_job(path: Path) -> RefreshJob:
    """Validate the job, exact input hashes and recipe without accessing raw data."""
    raw = read_file(path, MAX_MANIFEST)
    document = _mapping(json.loads(raw))
    if (
        set(document) != {"schema_version", "registry_commit", "inventory", "catalog", "recipe"}
        or type(document["schema_version"]) is not int
        or document["schema_version"] != 1
        or not isinstance(document["registry_commit"], str)
    ):
        raise ResearchDataError("Invalid research refresh job.")
    root = path.resolve().parent
    inventory_path = _input(root, document["inventory"])
    catalog_path = _input(root, document["catalog"])
    recipe_path = _input(root, document["recipe"])
    commit = document["registry_commit"]
    inventory = read_inventory(inventory_path, catalog_path, expected_commit=commit)
    plan = read_plan(recipe_path, inventory)
    if (
        inventory.manifest_sha256 != document["inventory"]["sha256"]
        or inventory.catalog_sha256 != document["catalog"]["sha256"]
        or plan.recipe_sha256 != document["recipe"]["sha256"]
    ):
        raise ResearchDataError("Refresh inputs changed during preflight.")
    # Validate selected source attribution and redistribution before any raw reads.
    sources = {
        source.path: {
            "dataset_id": source.dataset_id,
            "path": source.path,
            "sha256": source.pin.sha256,
            "size_bytes": source.pin.size_bytes,
        }
        for table in plan.tables
        for source in table.sources
    }
    _catalog_attribution(
        catalog_path,
        inventory.catalog_sha256,
        {"tables": [{"sources": list(sources.values())}]},
        inventory.commit,
    )
    return RefreshJob(sha256(raw), inventory_path, catalog_path, recipe_path, plan)


def _assert_inputs(job: RefreshJob) -> None:
    inventory = job.plan.inventory
    for path, digest in (
        (job.inventory_manifest, inventory.manifest_sha256),
        (job.registry_catalog, inventory.catalog_sha256),
        (job.recipe, job.plan.recipe_sha256),
    ):
        if sha256(read_file(path, _MAX_INPUT)) != digest:
            raise ResearchDataError("Refresh inputs changed after preflight.")


def _verified_entries(job: RefreshJob, archive: BlobStore, identity: str) -> tuple[TableEntry, ...]:
    """Read back the exact hosted manifest and every object, bypassing local caches."""
    raw = _read(archive, _catalog_key(identity, generic=True), MAX_MANIFEST)
    entries = parse_manifest(raw, identity)
    manifest = _mapping(json.loads(raw))
    inventory = job.plan.inventory
    expected_registry = {"repository": "DiogoRibeiro7/data", "commit": inventory.commit}
    if (
        manifest.get("schema_version") != 2
        or manifest.get("registry") != expected_registry
        or manifest.get("inventory_sha256") != inventory.manifest_sha256
        or manifest.get("catalog_sha256") != inventory.catalog_sha256
        or manifest.get("recipe_sha256") != job.plan.recipe_sha256
    ):
        raise ResearchDataError("Archived catalogue does not match the refresh job.")
    expected_sources = _catalog_attribution(
        job.registry_catalog, inventory.catalog_sha256, manifest, inventory.commit
    )
    if manifest["sources"] != expected_sources:
        raise ResearchDataError("Archived source attribution differs from the reviewed catalogue.")
    tables = {table.dataset_id: table for table in job.plan.tables}
    if set(tables) != {entry.definition.dataset_id for entry in entries}:
        raise ResearchDataError("Archived table inventory differs from the refresh job.")
    for entry in entries:
        table = tables[entry.definition.dataset_id]
        columns = [
            {"name": column.name, "type": column.kind, "nullable": column.nullable, "unit": None}
            for column in table.columns
        ]
        inputs = [
            {
                "dataset_id": source.dataset_id,
                "path": source.path,
                "sha256": source.pin.sha256,
                "size_bytes": source.pin.size_bytes,
            }
            for source in table.sources
        ]
        details = entry.generic_details or {}
        if (
            details.get("columns") != columns
            or details.get("source_inputs") != inputs
            or entry.definition.grain != table.grain
            or (table.expected_rows is not None and entry.rows != table.expected_rows)
        ):
            raise ResearchDataError("Archived table metadata differs from the reviewed recipe.")
        payload = _read(archive, _artifact_key(entry.parquet_sha256), entry.size_bytes)
        if len(payload) != entry.size_bytes or sha256(payload) != entry.parquet_sha256:
            raise ResearchDataError("Archived Parquet bytes failed refresh verification.")
    return entries


def _receipt(job: RefreshJob, identity: str) -> bytes:
    return canonical(
        {"schema_version": 1, "job_sha256": job.identity, "catalog_sha256": hash_value(identity)}
    )


def verify_refresh(job: RefreshJob, archive: BlobStore) -> dict[str, object]:
    """Verify the accepted exact job directly in the archive; no writes or raw requests."""
    _assert_inputs(job)
    payload = _read(archive, job.key, MAX_MANIFEST)
    document = _mapping(json.loads(payload))
    identity = hash_value(document.get("catalog_sha256"))
    if payload != _receipt(job, identity):
        raise ResearchDataError("Invalid immutable refresh acceptance record.")
    entries = _verified_entries(job, archive, identity)
    return {
        **job.describe(),
        "status": "verified",
        "catalog_sha256": identity,
        "acceptance_key": job.key,
        "tables": [entry.describe() for entry in entries],
    }


def refresh(
    job: RefreshJob, resolver: RawResolver, archive: BlobStore, work_root: Path
) -> dict[str, object]:
    """Publish once per reviewed job; replay verifies remote bytes instead of re-curating.

    Use a controlled single writer. A failed stage may leave verified raw cache
    files or unreferenced immutable archive objects, but acceptance is written
    only after complete publication and independent read-back.
    """
    _assert_inputs(job)
    if archive.exists(job.key):
        return {**verify_refresh(job, archive), "status": "reused"}
    root = work_root.expanduser().resolve()
    if root.is_relative_to(resolver.cache_root) or resolver.cache_root.is_relative_to(root):
        raise ResearchDataError("Refresh scratch directory overlaps the raw cache.")
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root) as directory:
        silver = Path(directory) / "silver"
        result = curate(job.plan, resolver, silver)
        manifest, candidates = from_generic(
            root=silver,
            manifest_sha256=hash_value(result["manifest_sha256"]),
            recipe=job.recipe,
            inventory_manifest=job.inventory_manifest,
            registry_catalog=job.registry_catalog,
            registry_commit=job.plan.inventory.commit,
        )
        _assert_inputs(job)
        publication = publish_catalogue(archive, manifest, candidates)
        identity = hash_value(publication["catalog_sha256"])
        _verified_entries(job, archive, identity)
        _immutable_put(archive, job.key, _receipt(job, identity), MAX_MANIFEST)
    return {**verify_refresh(job, archive), "status": "published"}
