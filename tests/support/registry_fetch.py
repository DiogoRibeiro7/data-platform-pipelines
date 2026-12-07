"""The registry fetch fixtures of the lab's ``test_registry_fetch``: options, payload, manifest.

The ONS refresh, job and fetch-retry tests import them. Each definition is the lab's; only the
imports name the modules here, and two type-only changes let ``mypy --strict`` pass: the
response URL is annotated, and ``read`` accepts ``None`` as ``BytesIO.read`` does (and still
asserts a positive bound).
"""

from __future__ import annotations

import hashlib
import json
from io import BytesIO
from pathlib import Path
from typing import Any

from data_platform_pipelines.registry.fetch import RegistryFetchOptions
from support.ons_pay_serving import PAY_CSV

OPTIONS = RegistryFetchOptions("DiogoRibeiro7/data", "a" * 40, "ons-gross-median-weekly-pay")
SOURCE = f"datasets/{OPTIONS.dataset_id}/raw/gross-median-weekly-pay.csv"
PAYLOAD = PAY_CSV.encode("utf-8-sig")
SECRET = "https://private-user:password@private-host/secret"


def _manifest(payload: bytes = PAYLOAD) -> dict[str, Any]:
    sha = hashlib.sha256(payload).hexdigest()
    return {
        "manifest_version": 1,
        "dataset_id": OPTIONS.dataset_id,
        "title": "Synthetic ONS pay",
        "lifecycle_status": "active",
        "registry": {"repository": OPTIONS.repository, "commit": OPTIONS.commit},
        "source": {
            "publisher": "Synthetic fixture",
            "url": "https://example.org/ons",
            "snapshot": "fixture",
            "retrieved_at": "2026-11-09",
        },
        "license": {
            "name": "CC0",
            "url": "https://example.org/license",
            "redistribution": "allowed",
        },
        "citation": "Synthetic fixture",
        "local_bytes_verified": False,
        "objects": [
            {
                "source_path": SOURCE,
                "source_uri": f"https://raw.githubusercontent.com/{OPTIONS.repository}/{OPTIONS.commit}/{SOURCE}",
                "sha256": sha,
                "role": "raw",
                "format": "csv",
                "storage_key": (
                    f"canonical/{OPTIONS.dataset_id}/{sha}/raw/gross-median-weekly-pay.csv"
                ),
                "size_bytes": len(payload),
            }
        ],
    }


def _write(tmp_path: Path, manifest: dict[str, Any]) -> Path:
    path = tmp_path / "handoff.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


class Response(BytesIO):
    """HTTP body that records bounded reads and exposes transport metadata."""

    def __init__(self, item: dict[str, Any], payload: bytes = PAYLOAD, **headers: str) -> None:
        super().__init__(payload)
        self.url: str = item["source_uri"]
        self.status = 200
        self.headers = headers
        self.read_sizes: list[int] = []

    def geturl(self) -> str:
        return self.url

    def read(self, size: int | None = -1) -> bytes:
        assert size is not None and size > 0
        self.read_sizes.append(size)
        return super().read(size)


def _args(path: Path) -> list[str]:
    return [
        "registry-ingest",
        "--manifest",
        str(path),
        "--fetch",
        "--registry-repository",
        OPTIONS.repository,
        "--registry-commit",
        OPTIONS.commit,
        "--dataset-id",
        OPTIONS.dataset_id,
    ]
