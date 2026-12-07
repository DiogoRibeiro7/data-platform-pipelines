"""Publish or retrieve an immutable, independently pinned economic snapshot bundle."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

from data_platform_connectors.object_storage.local import BlobStore, LocalBlobStore
from data_platform_connectors.object_storage.roles import StorageRole, resolve_object_store

PREFIX = "economic-dashboard/v1"
HEX = re.compile(r"[a-f0-9]{64}")
SERIES_PATH = re.compile(
    r"(worldbank|eurostat|undp)/[A-Z]{3}/[A-Za-z0-9_.-]+\.csv(?:\.meta\.json)?"
)
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")


def digest(payload: bytes) -> str:
    """Compute the SHA-256 identity of exact object bytes."""
    return hashlib.sha256(payload).hexdigest()


def inventory(payload: bytes, pin: str, *, source_repository: str) -> dict[str, tuple[str, int]]:
    """Validate the manifest against an independently selected identity.

    ``source_repository`` is the ``owner/name`` of the dashboard repository the bundle must come
    from. It has no default: it names a deployment's repository, which the caller supplies.
    """
    if not isinstance(source_repository, str) or not REPOSITORY.fullmatch(source_repository):
        raise ValueError("Invalid source repository")
    if not HEX.fullmatch(pin) or digest(payload) != pin:
        raise ValueError("Manifest hash mismatch")
    manifest = json.loads(payload)
    if (
        manifest.get("schemaVersion") != 1
        or manifest.get("sourceRepository") != source_repository
        or not re.fullmatch(r"[a-f0-9]{40}", manifest.get("sourceCommit", ""))
    ):
        raise ValueError("Invalid bundle source")
    parent = manifest.get("parentManifestSha256")
    if parent is not None and (not isinstance(parent, str) or not HEX.fullmatch(parent)):
        raise ValueError("Invalid parent manifest identity")
    files: dict[str, tuple[str, int]] = {}
    for entry in manifest["files"]:
        name, sha, size = entry["path"], entry["sha256"], entry["size"]
        if (
            not SERIES_PATH.fullmatch(name)
            or not HEX.fullmatch(sha)
            or type(size) is not int
            or not 0 < size <= 1_000_000
            or name in files
        ):
            raise ValueError("Invalid bundle object")
        files[name] = (sha, size)
    csvs = {name for name in files if name.endswith(".csv")}
    if (
        not csvs
        or len(csvs) != manifest["seriesCount"]
        or set(files) != csvs | {name + ".meta.json" for name in csvs}
    ):
        raise ValueError("Incomplete bundle")
    return files


def checked(payload: bytes, expected: tuple[str, int]) -> bytes:
    """Reject changed bytes and unexpected lengths."""
    if (digest(payload), len(payload)) != expected:
        raise ValueError("Object integrity mismatch")
    return payload


def put_immutable(store: BlobStore, key: str, payload: bytes) -> None:
    """Reuse identical objects; refuse to overwrite conflicting bytes."""
    if not store.exists(key):
        store.put_bytes(key, payload)
    if store.get_bytes(key) != payload:
        raise ValueError("Archive object conflict")


def publish(store: BlobStore, root: Path, pin: str, *, source_repository: str) -> None:
    """Validate the full bundle, publish objects, then publish the manifest last."""
    manifest = (root / "manifest.json").read_bytes()
    files = inventory(manifest, pin, source_repository=source_repository)
    contents = {
        name: checked((root / name).read_bytes(), expected) for name, expected in files.items()
    }
    parent = json.loads(manifest).get("parentManifestSha256")
    if parent is not None:
        parent_manifest = store.get_bytes(f"{PREFIX}/{parent}/manifest.json")
        parent_files = inventory(parent_manifest, parent, source_repository=source_repository)
        if set(parent_files) != set(files):
            raise ValueError("Parent inventory differs")
        for name, expected in parent_files.items():
            checked(store.get_bytes(f"{PREFIX}/{parent}/{name}"), expected)
    prefix = f"{PREFIX}/{pin}"
    for name, payload in contents.items():
        put_immutable(store, f"{prefix}/{name}", payload)
    put_immutable(store, f"{prefix}/manifest.json", manifest)


def retrieve(store: BlobStore, root: Path, pin: str, *, source_repository: str) -> None:
    """Read back every object before creating a new local bundle directory."""
    if not HEX.fullmatch(pin):
        raise ValueError("Invalid manifest pin")
    prefix = f"{PREFIX}/{pin}"
    manifest = store.get_bytes(f"{prefix}/manifest.json")
    files = inventory(manifest, pin, source_repository=source_repository)
    contents = {
        name: checked(store.get_bytes(f"{prefix}/{name}"), expected)
        for name, expected in files.items()
    }
    root.mkdir(parents=False, exist_ok=False)
    for name, payload in contents.items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
    (root / "manifest.json").write_bytes(manifest)


def main() -> None:
    """Run explicit publication or independent read-back using existing storage roles."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("publish", "retrieve"))
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--pin", required=True)
    parser.add_argument("--local-archive", type=Path)
    parser.add_argument(
        "--source-repository",
        required=True,
        help="owner/name of the dashboard repository the bundle must come from",
    )
    args = parser.parse_args()
    role = StorageRole.CURATED_PUBLISH if args.operation == "publish" else StorageRole.CURATED_READ
    store: BlobStore = (
        LocalBlobStore(args.local_archive)
        if args.local_archive
        else resolve_object_store(
            role, allow_legacy_credentials=False, allow_legacy_locations=False
        ).open()
    )
    operation = publish if args.operation == "publish" else retrieve
    operation(store, args.bundle, args.pin, source_repository=args.source_repository)
    print(json.dumps({"operation": args.operation, "manifestSha256": args.pin}))


if __name__ == "__main__":
    main()
