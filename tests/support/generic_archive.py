"""The generic Silver batch of the lab's ``test_generic_archive``, and the fixture it builds on.

``test_research_refresh`` builds its refresh job from ``_batch``. Both lab test modules,
``test_generic_archive`` and ``test_generic_curation`` (``_fixture``), went to
data-platform-lakehouse with the code they test. Each definition here is the lab's, unchanged;
only the imports name the lakehouse's modules.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from data_platform_lakehouse.archive.catalogue import canonical
from data_platform_lakehouse.curation.generic import curate, read_plan
from data_platform_lakehouse.raw.inventory import Inventory, InventoryFile, read_inventory
from data_platform_lakehouse.raw.mirror import RawPin, RawResolver


def _fixture(
    root: Path, payloads: list[bytes], kind: str = "csv"
) -> tuple[Inventory, RawResolver, Path]:
    inputs: list[InventoryFile] = []
    cache = root / "cache"
    for index, payload in enumerate(payloads):
        pin = RawPin(hashlib.sha256(payload).hexdigest(), len(payload))
        target = cache / pin.key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        inputs.append(InventoryFile("example", f"datasets/example/raw/{index}", pin))
    inventory = Inventory("a" * 40, "b" * 64, "c" * 64, tuple(inputs))
    recipe = root / "recipe.json"
    recipe.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tables": [
                    {
                        "dataset_id": "example.observations",
                        "sources": [item.path for item in inputs],
                        "format": kind,
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "expected_rows": 2,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return inventory, RawResolver(cache), recipe


def _batch(root: Path) -> list[str]:
    inventory, resolver, recipe = _fixture(root, [b"year,value\n2020,1.5\n2021,\n"])
    manifest = root / "inventory.json"
    manifest.write_bytes(
        canonical(
            {
                "commit": inventory.commit,
                "key_format": "sha256/<sha256 of the file bytes>",
                "files": [
                    {
                        "dataset_id": item.dataset_id,
                        "path": item.path,
                        "sha256": item.pin.sha256,
                        "bytes": item.pin.size_bytes,
                        "key": item.pin.key,
                    }
                    for item in inventory.files
                ],
            }
        )
    )
    catalog = root / "catalog.json"
    catalog.write_bytes(
        canonical(
            {
                "schema_version": 1,
                "datasets": [
                    {
                        "id": "example",
                        "path": "datasets/example",
                        "title": "Example annual observations",
                        "description": "Reviewed source values",
                        "snapshot": "2021",
                        "source": {
                            "publisher": "Example publisher",
                            "url": "https://example.org/source",
                        },
                        "license": {
                            "name": "CC BY 4.0",
                            "url": "https://creativecommons.org/licenses/by/4.0/",
                            "redistribution": "allowed",
                        },
                    }
                ],
            }
        )
    )
    trusted = read_inventory(manifest, catalog, expected_commit=inventory.commit)
    output = root / "silver"
    result = curate(read_plan(recipe, trusted), resolver, output)
    return [
        "--work-root",
        str(output),
        "--curation-manifest-sha256",
        str(result["manifest_sha256"]),
        "--recipe",
        str(recipe),
        "--inventory-manifest",
        str(manifest),
        "--registry-catalog",
        str(catalog),
        "--registry-commit",
        inventory.commit,
    ]
