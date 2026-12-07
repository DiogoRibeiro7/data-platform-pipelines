"""Verify independent research pins, safe previews and immutable batch replay."""

from __future__ import annotations

import hashlib
import json
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.cli.main import main as platform_main
from data_platform_pipelines.gdp_resilience import bronze as gdp_resilience_batch
from data_platform_pipelines.gdp_resilience.bronze import (
    execute_batch,
    prepare_batch,
    read_sources,
)
from data_platform_pipelines.registry import fetch as registry_fetch
from data_platform_pipelines.registry.fetch import RegistryFetchOptions
from data_platform_pipelines.registry.handoff import HandoffError

ROOT = Path(__file__).resolve().parents[1]

# A dependency-free JSON fixture, independent of optional serving libraries.
OPTIONS = RegistryFetchOptions("DiogoRibeiro7/data", "a" * 40, "synthetic-gdp")
PAYLOAD = b'{"value":100}\n'
SOURCE = f"datasets/{OPTIONS.dataset_id}/raw/observations.json"


def _manifest() -> dict[str, Any]:
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    return {
        "manifest_version": 1,
        "dataset_id": OPTIONS.dataset_id,
        "title": "Synthetic GDP snapshot",
        "lifecycle_status": "active",
        "registry": {"repository": OPTIONS.repository, "commit": OPTIONS.commit},
        "source": {
            "publisher": "Synthetic fixture",
            "url": "https://example.org/gdp",
            "snapshot": "fixture",
            "retrieved_at": "2026-11-26",
        },
        "license": {
            "name": "CC0",
            "url": "https://example.org/license",
            "redistribution": "allowed",
        },
        "citation": "Synthetic GDP fixture",
        "local_bytes_verified": True,
        "checkout_identity_verified": True,
        "objects": [
            {
                "source_path": SOURCE,
                "source_uri": (
                    f"https://raw.githubusercontent.com/{OPTIONS.repository}/"
                    f"{OPTIONS.commit}/{SOURCE}"
                ),
                "sha256": digest,
                "role": "raw",
                "format": "json",
                "storage_key": f"canonical/{OPTIONS.dataset_id}/{digest}/raw/observations.json",
                "size_bytes": len(PAYLOAD),
            }
        ],
    }


class Response(BytesIO):
    """Minimal complete HTTP response for the existing verified fetch engine."""

    def __init__(self, item: dict[str, Any]) -> None:
        super().__init__(PAYLOAD)
        self.url: str = item["source_uri"]
        self.status = 200
        self.headers = {"Content-Length": str(len(PAYLOAD))}

    def geturl(self) -> str:
        return self.url


def _fixture(tmp_path: Path) -> tuple[Path, Path]:
    """Write synthetic trusted pins and a matching handoff."""
    handoff = _manifest()
    obj = handoff["objects"][0]
    directory = tmp_path / "handoffs"
    directory.mkdir()
    manifest = directory / f"{OPTIONS.dataset_id}.json"
    manifest.write_text(json.dumps(handoff), encoding="utf-8")
    config = tmp_path / "sources.json"
    config.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "registry_repository": OPTIONS.repository,
                "datasets": [
                    {
                        "dataset_id": OPTIONS.dataset_id,
                        "registry_commit": OPTIONS.commit,
                        "objects": [{k: obj[k] for k in ("source_path", "sha256", "size_bytes")}],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return config, directory


def test_research_inventory_has_four_approved_snapshots() -> None:
    pins = read_sources(ROOT / "configs/gdp-resilience-sources.json")
    assert [len(pin.objects) for pin in pins] == [25, 16, 7, 5]
    assert sum(obj.size_bytes for pin in pins for obj in pin.objects) == 8_518_600


def test_batch_preview_does_not_construct_storage(tmp_path: Path) -> None:
    config, directory = _fixture(tmp_path)
    with patch.object(gdp_resilience_batch, "_store", side_effect=AssertionError("store created")):
        platform_main(
            [
                "gdp-resilience-ingest",
                "--sources",
                str(config),
                "--handoff-dir",
                str(directory),
                "--backend",
                "s3",
            ]
        )


def test_reject_incomplete_or_changed_handoff(tmp_path: Path) -> None:
    config, directory = _fixture(tmp_path)
    pin = read_sources(config)
    manifest = directory / f"{OPTIONS.dataset_id}.json"
    payload = json.loads(manifest.read_text())
    payload["checkout_identity_verified"] = False
    manifest.write_text(json.dumps(payload))
    with pytest.raises(HandoffError, match="checkout verification"):
        prepare_batch(pin, directory)
    payload["checkout_identity_verified"] = True
    digest = hashlib.sha256(b"changed").hexdigest()
    item = payload["objects"][0]
    item["sha256"] = digest
    item["storage_key"] = item["storage_key"].replace(pin[0].objects[0].sha256, digest)
    manifest.write_text(json.dumps(payload))
    with pytest.raises(HandoffError, match="inventory mismatch"):
        prepare_batch(pin, directory)


def test_batch_ingestion_and_cached_replay(tmp_path: Path) -> None:
    config, directory = _fixture(tmp_path)
    prepared = prepare_batch(read_sources(config), directory)
    manifest = json.loads(prepared[0].manifest_path.read_text())
    item = manifest["objects"][0]
    opener = Mock()
    opener.open.return_value = Response(item)
    store = LocalBlobStore(tmp_path / "objects")
    receipts = tmp_path / "receipts"
    with patch.object(registry_fetch, "build_opener", return_value=opener):
        first = execute_batch(prepared, store, receipts)
    assert first[0]["files_published"] == 1
    assert store.get_bytes(item["storage_key"]) == PAYLOAD
    with patch.object(registry_fetch, "build_opener", side_effect=AssertionError("HTTP opened")):
        second = execute_batch(prepared, store, receipts)
    assert second[0]["files_published"] == 0
    assert second[0]["files_reused"] == 1
    receipt = json.loads(Path(second[0]["receipt_path"]).read_text())
    assert receipt["fetch_statistics"]["downloaded_bytes"] == 0
    assert receipt["manifest_sha256"] == prepared[0].manifest_sha256


def test_changed_manifest_after_preflight_fails_before_network(tmp_path: Path) -> None:
    config, directory = _fixture(tmp_path)
    prepared = prepare_batch(read_sources(config), directory)
    manifest = prepared[0].manifest_path
    manifest.write_bytes(manifest.read_bytes() + b"\n")
    with (
        patch.object(registry_fetch, "build_opener", side_effect=AssertionError("HTTP opened")),
        pytest.raises(HandoffError, match="planned manifest"),
    ):
        execute_batch(prepared, LocalBlobStore(tmp_path / "objects"), tmp_path / "receipts")
