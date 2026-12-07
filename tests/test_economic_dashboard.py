"""Tests for pinned economic snapshot handoffs."""

import json
from pathlib import Path

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.economic_dashboard.bundle import digest, publish, retrieve

REPOSITORY = "example-owner/example-dashboard"
"""A fictional dashboard repository: the deployment supplies the real one."""


def test_publish_replay_and_retrieve(tmp_path: Path) -> None:
    root = tmp_path / "input"
    root.mkdir()
    files = {
        "worldbank/PRT/test.csv": b"year,value\n2023,1\n",
        "worldbank/PRT/test.csv.meta.json": b"{}",
    }
    for name, payload in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    manifest = json.dumps(
        {
            "schemaVersion": 1,
            "sourceRepository": REPOSITORY,
            "sourceCommit": "a" * 40,
            "seriesCount": 1,
            "files": [
                {"path": name, "sha256": digest(payload), "size": len(payload)}
                for name, payload in files.items()
            ],
        }
    ).encode()
    (root / "manifest.json").write_bytes(manifest)
    pin = digest(manifest)
    store = LocalBlobStore(tmp_path / "archive")
    publish(store, root, pin, source_repository=REPOSITORY)
    publish(store, root, pin, source_repository=REPOSITORY)
    output = tmp_path / "output"
    retrieve(store, output, pin, source_repository=REPOSITORY)
    for name, payload in files.items():
        assert (output / name).read_bytes() == payload
    with pytest.raises(ValueError, match="Manifest hash mismatch"):
        publish(store, root, "0" * 64, source_repository=REPOSITORY)
    (root / next(iter(files))).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="Object integrity mismatch"):
        publish(store, root, pin, source_repository=REPOSITORY)


def test_child_requires_verified_parent(tmp_path: Path) -> None:
    root = tmp_path / "input"
    root.mkdir()
    name = "worldbank/PRT/test.csv"
    files = {name: b"year,value\n2023,1\n", name + ".meta.json": b"{}"}
    for key, payload in files.items():
        target = root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
    manifest = {
        "schemaVersion": 1,
        "sourceRepository": REPOSITORY,
        "sourceCommit": "a" * 40,
        "seriesCount": 1,
        "files": [
            {"path": key, "sha256": digest(payload), "size": len(payload)}
            for key, payload in files.items()
        ],
    }
    parent_bytes = json.dumps(manifest).encode()
    parent_pin = digest(parent_bytes)
    (root / "manifest.json").write_bytes(parent_bytes)
    store = LocalBlobStore(tmp_path / "archive")
    publish(store, root, parent_pin, source_repository=REPOSITORY)
    child_bytes = json.dumps({**manifest, "parentManifestSha256": parent_pin}).encode()
    child_pin = digest(child_bytes)
    (root / "manifest.json").write_bytes(child_bytes)
    publish(store, root, child_pin, source_repository=REPOSITORY)
    retrieve(store, tmp_path / "child", child_pin, source_repository=REPOSITORY)
    store.put_bytes(f"economic-dashboard/v1/{parent_pin}/{name}", b"damaged")
    with pytest.raises(ValueError, match="Object integrity mismatch"):
        publish(store, root, child_pin, source_repository=REPOSITORY)
