"""Shared research catalogue, real ONS curation and exact offline dependency tests."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_lakehouse.archive.catalogue import (
    DataCatalog,
    ResearchDataError,
    publish_catalogue,
    sha256,
)
from test_ons_pay_curation import _ingested_fixture

from data_platform_pipelines.archive.adapters import from_ons
from data_platform_pipelines.archive.definitions import DEFINITIONS, describe_models
from data_platform_pipelines.ons_pay.curation import curate_ons_pay

pytest.importorskip("duckdb")


def _archive(tmp_path: Path) -> tuple[LocalBlobStore, dict[str, object]]:
    store, receipt = _ingested_fixture(tmp_path)
    root = tmp_path / "curated"
    curated = curate_ons_pay(input_receipt=receipt, store=store, output_root=root)
    source = json.loads(curated.receipt_path.read_text())["input"]
    manifest, candidates = from_ons(root, source["registry_commit"], source["source_sha256"])
    archive = LocalBlobStore(tmp_path / "archive")
    result = publish_catalogue(archive, manifest, candidates)
    assert result["files_published"] == 3 and result["catalogue_published"] is True
    again = publish_catalogue(archive, manifest, candidates)
    assert again["catalog_sha256"] == result["catalog_sha256"]
    assert again["files_reused"] == 3 and again["catalogue_published"] is False
    return archive, result


def test_models_are_not_available_data(tmp_path: Path) -> None:
    assert len(DEFINITIONS) == len(describe_models()) == 13
    assert {item["state"] for item in describe_models()} == {"model_defined"}
    assert DataCatalog(tmp_path / "unused").list() == ()
    assert not (tmp_path / "unused").exists()


def test_ons_archive_search_pin_and_offline_cache(tmp_path: Path) -> None:
    archive, _ = _archive(tmp_path)
    root = tmp_path / "cache"
    catalog = DataCatalog(root, store=archive)
    entries = catalog.search("unweighted")
    assert len(entries) == 1
    entry = entries[0]
    assert entry.definition.dataset_id == "ons-pay.geography_year"
    assert (entry.rows, entry.first_year, entry.last_year) == (5, 2022, 2025)
    assert entry.geographies == ("Local Authority District", "Region")
    pin = entry.pin(("geography", "pay_year", "median_area_weekly_pay_gbp"))
    resolved = catalog.load(pin)
    assert sha256(resolved.path.read_bytes()) == pin.parquet_sha256
    assert resolved.selected_columns == pin.columns
    offline = DataCatalog(root)
    with patch(
        "data_platform_lakehouse.archive.catalogue._read",
        side_effect=AssertionError("unexpected archive read"),
    ):
        assert offline.load(pin).path == resolved.path
        assert catalog.load(pin).path == resolved.path
    # An existing corrupted cache is never silently replaced from the archive.
    resolved.path.write_bytes(b"corrupt")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        catalog.load(pin)
    assert resolved.path.read_bytes() == b"corrupt"
