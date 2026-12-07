"""Load the research study's immutable source snapshots through the existing BlobStore.

The independently pinned inventory is compared with every trusted registry handoff
before any destination is constructed. This command does not curate or publish SQL.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from data_platform_connectors.object_storage.local import BlobStore, LocalBlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore

from data_platform_pipelines.registry.fetch import (
    RegistryFetchOptions,
    ingest_registry_fetch,
    plan_registry_fetch,
)
from data_platform_pipelines.registry.handoff import HandoffError

REPOSITORY = "DiogoRibeiro7/data"
MAX_PLAN_BYTES = 1024 * 1024
MAX_OBJECT_BYTES = 16 * 1024 * 1024
MAX_TOTAL_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class ObjectPin:
    """The independently reviewed canonical object identity."""

    source_path: str
    sha256: str
    size_bytes: int


@dataclass(frozen=True, slots=True)
class SourcePin:
    """A complete canonical dataset inventory at an exact registry revision."""

    dataset_id: str
    commit: str
    objects: tuple[ObjectPin, ...]


@dataclass(frozen=True, slots=True)
class PreparedSource:
    """Bind the preflighted handoff bytes to its later execution."""

    pin: SourcePin
    manifest_path: Path
    manifest_sha256: str
    options: RegistryFetchOptions


def _read_json(path: Path) -> tuple[bytes, dict[str, Any]]:
    """Read bounded JSON, rejecting a missing or non-object document."""
    with path.open("rb") as stream:
        raw = stream.read(MAX_PLAN_BYTES + 1)
    if len(raw) > MAX_PLAN_BYTES:
        raise HandoffError("Source inventory or handoff exceeds the 1 MiB limit.")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise HandoffError("Source inventory or handoff must be a JSON object.")
    return raw, value


def read_sources(path: Path) -> tuple[SourcePin, ...]:
    """Read independently reviewed dataset, path, SHA-256 and size pins."""
    _, document = _read_json(path)
    if document.get("schema_version") != 1 or document.get("registry_repository") != REPOSITORY:
        raise HandoffError("Unsupported source inventory.")
    datasets = document.get("datasets")
    if not isinstance(datasets, list) or not datasets:
        raise HandoffError("Source inventory must declare datasets.")
    result: list[SourcePin] = []
    seen: set[str] = set()
    for entry in datasets:
        if not isinstance(entry, dict):
            raise HandoffError("Invalid source inventory entry.")
        dataset, commit = entry.get("dataset_id"), entry.get("registry_commit")
        if (
            not isinstance(dataset, str)
            or re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", dataset) is None
            or dataset in seen
            or not isinstance(commit, str)
            or re.fullmatch(r"[0-9a-f]{40}", commit) is None
        ):
            raise HandoffError("Invalid or duplicate pinned dataset identity.")
        items = entry.get("objects")
        if not isinstance(items, list) or not items or len(items) > 256:
            raise HandoffError("Invalid pinned object inventory.")
        objects: list[ObjectPin] = []
        paths: set[str] = set()
        for item in items:
            if not isinstance(item, dict):
                raise HandoffError("Invalid object pin.")
            source, digest, size = (
                item.get("source_path"),
                item.get("sha256"),
                item.get("size_bytes"),
            )
            if (
                not isinstance(source, str)
                or not source.startswith(f"datasets/{dataset}/raw/")
                or source in paths
                or not isinstance(digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None
                or type(size) is not int
                or not 0 <= size <= MAX_OBJECT_BYTES
            ):
                raise HandoffError("Invalid or duplicate object pin.")
            paths.add(source)
            objects.append(ObjectPin(source, digest, size))
        if sum(item.size_bytes for item in objects) > MAX_TOTAL_BYTES:
            raise HandoffError("Pinned inventory exceeds the transfer budget.")
        seen.add(dataset)
        result.append(SourcePin(dataset, commit, tuple(objects)))
    return tuple(result)


def prepare_batch(sources: tuple[SourcePin, ...], handoff_dir: Path) -> tuple[PreparedSource, ...]:
    """Validate all handoffs without network requests or destination writes."""
    prepared: list[PreparedSource] = []
    for pin in sources:
        manifest = handoff_dir / f"{pin.dataset_id}.json"
        raw, document = _read_json(manifest)
        digest = hashlib.sha256(raw).hexdigest()
        if (
            document.get("local_bytes_verified") is not True
            or document.get("checkout_identity_verified") is not True
        ):
            raise HandoffError(
                "Require handoffs generated with local and Git checkout verification."
            )
        options = RegistryFetchOptions(
            repository=REPOSITORY,
            commit=pin.commit,
            dataset_id=pin.dataset_id,
            max_object_bytes=MAX_OBJECT_BYTES,
            max_total_bytes=MAX_TOTAL_BYTES,
            max_attempts=3,
            reuse_verified=True,
        )
        plan = plan_registry_fetch(manifest_path=manifest, options=options)
        actual = {(item.source_path, item.sha256, item.size_bytes) for item in plan.objects}
        expected = {(item.source_path, item.sha256, item.size_bytes) for item in pin.objects}
        if actual != expected or len(plan.objects) != len(pin.objects):
            raise HandoffError(f"Object inventory mismatch for {pin.dataset_id}.")
        if hashlib.sha256(manifest.read_bytes()).hexdigest() != digest:
            raise HandoffError("Handoff changed during preflight.")
        prepared.append(PreparedSource(pin, manifest, digest, options))
    return tuple(prepared)


def execute_batch(
    prepared: tuple[PreparedSource, ...], store: BlobStore, receipt_dir: Path
) -> list[dict[str, Any]]:
    """Reuse the existing ingestion engine, retaining one durable receipt per source."""
    results: list[dict[str, Any]] = []
    for source in prepared:
        result = ingest_registry_fetch(
            manifest_path=source.manifest_path,
            options=source.options,
            store=store,
            receipt_dir=receipt_dir,
            expected_manifest_sha256=source.manifest_sha256,
        )
        results.append(
            {
                "dataset_id": result.dataset_id,
                "registry_commit": source.pin.commit,
                "manifest_sha256": source.manifest_sha256,
                "run_id": result.run_id,
                "files_published": result.files_published,
                "files_reused": result.files_reused,
                "bytes_verified": result.bytes_verified,
                "receipt_path": str(result.receipt_path),
            }
        )
    return results


def _store(args: argparse.Namespace) -> BlobStore:
    """Construct the explicitly selected destination only for an apply operation."""
    if args.backend == "local":
        return LocalBlobStore(args.root)
    bucket = args.bucket or os.getenv("DPL_S3_BUCKET")
    endpoint = args.endpoint_url or os.getenv("DPL_S3_ENDPOINT_URL")
    if not bucket or not endpoint:
        raise HandoffError("S3 apply requires an explicit bucket and endpoint.")
    return S3BlobStore.from_boto3(
        bucket=bucket,
        endpoint_url=endpoint,
        region_name=args.region or os.getenv("AWS_DEFAULT_REGION"),
        access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        key_prefix=args.key_prefix,
    )


def main(argv: list[str] | None = None) -> None:
    """Preview a pinned batch by default; apply only when explicitly requested."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--sources", type=Path, required=True)
    parser.add_argument("--handoff-dir", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=Path("../data/object-store"))
    parser.add_argument("--receipt-dir", type=Path, default=Path("../data/manifests"))
    parser.add_argument("--backend", choices=("local", "s3"), default="local")
    parser.add_argument("--bucket")
    parser.add_argument("--endpoint-url")
    parser.add_argument("--region")
    parser.add_argument("--key-prefix", default="research/raw")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        prepared = prepare_batch(read_sources(args.sources), args.handoff_dir)
    except (OSError, ValueError, TypeError) as exc:
        # The input is a trusted local configuration, not a remote response.
        print(json.dumps({"error": {"code": "invalid_batch", "message": str(exc)}}))
        raise SystemExit(2) from None
    if not args.apply:
        print(
            json.dumps(
                {
                    "operation": "gdp_resilience_ingestion_plan",
                    "backend": args.backend,
                    "datasets": [
                        {
                            "dataset_id": item.pin.dataset_id,
                            "registry_commit": item.pin.commit,
                            "manifest_sha256": item.manifest_sha256,
                            "objects": len(item.pin.objects),
                            "bytes": sum(obj.size_bytes for obj in item.pin.objects),
                        }
                        for item in prepared
                    ],
                },
                indent=2,
            )
        )
        return
    try:
        results = execute_batch(prepared, _store(args), args.receipt_dir)
    except Exception:
        # Transport/storage errors can include credentials. Existing successful
        # per-dataset receipts remain available for verified replay.
        print(json.dumps({"error": {"code": "ingestion_error", "message": "Batch incomplete."}}))
        raise SystemExit(1) from None
    print(json.dumps({"operation": "gdp_resilience_ingestion", "datasets": results}, indent=2))


if __name__ == "__main__":
    main()
