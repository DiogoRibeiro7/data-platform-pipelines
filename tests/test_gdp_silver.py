"""Silver source semantics, receipt validation, and typed Parquet regression tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.gdp_resilience import decode as decode
from data_platform_pipelines.gdp_resilience.decode import (
    A10,
    A64,
    CWON,
    WDI,
    RawFile,
    SilverError,
    eurostat_rows,
    world_bank_rows,
)
from data_platform_pipelines.gdp_resilience.silver import (
    EUROSTAT_COLUMNS,
    EUROSTAT_KEY,
    _connect,
    prepare_silver,
    verified_files,
    write_parquet,
)

COMMIT = "a" * 40


def _raw(path: str, data: object) -> RawFile:
    payload = json.dumps(data).encode()
    return RawFile(path, hashlib.sha256(payload).hexdigest(), payload)


def _cube() -> dict[str, Any]:
    # Deliberately use a different axis order from the A10 source.
    dimensions = {
        "unit": ["CP_MEUR", "CLV20_MEUR"],
        "geo": ["PT"],
        "nace_r2": ["C"],
        "na_item": ["B1G"],
        "freq": ["A"],
        "time": ["2000", "2001"],
    }
    return {
        "id": list(dimensions),
        "size": [len(codes) for codes in dimensions.values()],
        "dimension": {
            name: {"category": {"index": {code: i for i, code in enumerate(codes)}}}
            for name, codes in dimensions.items()
        },
        "value": {"0": 0, "1": None, "2": 1.25},
        "status": {"1": "u", "3": "p"},
    }


def test_eurostat_preserves_units_nulls_and_flag_only_absence() -> None:
    raw = _raw("raw/nama_10_a10.json", _cube())
    rows = list(eurostat_rows(A10, COMMIT, "nama_10_a10", raw))
    assert [(row[4], row[8], row[9], row[10], row[11]) for row in rows] == [
        ("CP_MEUR", 2000, "observed", 0.0, None),
        ("CP_MEUR", 2001, "explicit_null", None, "u"),
        ("CLV20_MEUR", 2000, "observed", 1.25, None),
        ("CLV20_MEUR", 2001, "absent", None, "p"),
    ]
    assert [row[-1] for row in rows] == [0, 1, 2, 3]
    assert all(row[-2] == raw.sha256 for row in rows)


@pytest.mark.parametrize("fault", ["position", "boolean", "flag", "duplicate_index", "size"])
def test_eurostat_rejects_malformed_source(fault: str) -> None:
    cube = _cube()
    if fault == "position":
        cube["value"]["4"] = 1
    elif fault == "boolean":
        cube["value"]["0"] = True
    elif fault == "flag":
        cube["status"]["1"] = 2
    elif fault == "duplicate_index":
        cube["dimension"]["unit"]["category"]["index"]["CLV20_MEUR"] = 0
    else:
        cube["value"] = [1]
    with pytest.raises(SilverError):
        list(eurostat_rows(A10, COMMIT, "nama_10_a10", _raw("source.json", cube)))


def test_world_bank_requested_grid_conserves_source_coverage() -> None:
    code = "NY.GDP.MKTP.CD"
    countries = ("PRT", "USA")
    records = [
        {
            "indicator": {"id": code},
            "countryiso3code": country,
            "date": "2025",
            "value": value,
            "unit": "",
            "obs_status": "",
            "decimal": 0,
        }
        for country, value in (("PRT", 0), ("USA", None))
    ]
    manifest = {
        "source_id": "2",
        "start": 1995,
        "end": 2025,
        "countries": list(countries),
        "coverage": {code: {"records": 2, "observed": 1, "explicit_nulls": 1, "absent_cells": 60}},
    }
    files = {
        "raw/acquisition-manifest.json": _raw("manifest.json", manifest),
        f"raw/{code}.metadata.json": _raw(
            "metadata.json", [{}, [{"id": code, "name": "GDP", "source": {"id": "2"}}]]
        ),
        f"raw/{code}.page-1.json": _raw(
            "page-1.json", [{"sourceid": "2", "page": 1, "pages": 1, "total": 2}, records]
        ),
    }
    with (
        patch.object(decode, "COUNTRIES", countries),
        patch.object(decode, "WDI_UNITS", {code: "current_usd"}),
    ):
        rows = list(world_bank_rows(WDI, COMMIT, files))
        assert len(rows) == 62
        assert sum(row[11] == "absent" for row in rows) == 60
        assert sum(row[11] == "explicit_null" for row in rows) == 1
        assert next(row for row in rows if row[11] == "observed")[12] == 0.0
        assert all(
            row[13] == "manifest.json" and row[-1] is None for row in rows if row[11] == "absent"
        )
        records.append(records[0])
        files[f"raw/{code}.page-1.json"] = _raw(
            "page-1.json", [{"sourceid": "2", "page": 1, "pages": 1, "total": 3}, records]
        )
        with pytest.raises(SilverError, match="duplicate"):
            list(world_bank_rows(WDI, COMMIT, files))


def _receipt_fixture(tmp_path: Path) -> tuple[Path, Path, Path, Path, LocalBlobStore]:
    """Create four synthetic handoffs and corresponding stored-object receipts."""
    handoffs, receipts = tmp_path / "handoffs", tmp_path / "receipts"
    handoffs.mkdir()
    receipts.mkdir()
    store = LocalBlobStore(tmp_path / "store")
    pins = []
    summary = []
    for index, dataset in enumerate((WDI, CWON, A10, A64)):
        payload = b'{"value":100}\n'
        digest = hashlib.sha256(payload).hexdigest()
        source_path = f"datasets/{dataset}/raw/source.json"
        key = f"canonical/{dataset}/{digest}/raw/source.json"
        obj = {
            "source_path": source_path,
            "source_uri": (
                f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/{source_path}"
            ),
            "sha256": digest,
            "size_bytes": len(payload),
            "role": "raw",
            "format": "json",
            "storage_key": key,
        }
        handoff = {
            "manifest_version": 1,
            "dataset_id": dataset,
            "registry": {"repository": "DiogoRibeiro7/data", "commit": COMMIT},
            "title": "Synthetic fixture",
            "lifecycle_status": "active",
            "source": {
                "publisher": "Fixture",
                "url": "https://example.org",
                "snapshot": "fixture",
                "retrieved_at": "2026-11-26",
            },
            "license": {
                "name": "CC0",
                "url": "https://example.org/license",
                "redistribution": "allowed",
            },
            "citation": "Synthetic fixture",
            "local_bytes_verified": True,
            "checkout_identity_verified": True,
            "objects": [obj],
        }
        raw = json.dumps(handoff).encode()
        (handoffs / f"{dataset}.json").write_bytes(raw)
        run_id = f"{index:032x}"
        manifest_sha = hashlib.sha256(raw).hexdigest()
        counts = {"files_published": 1, "files_reused": 0, "bytes_verified": len(payload)}
        receipt = {
            "pipeline_name": "registry_handoff_ingestion",
            "status": "success",
            "manifest_version": 1,
            "manifest_sha256": manifest_sha,
            "dataset_id": dataset,
            "run_id": run_id,
            "registry": handoff["registry"],
            "objects": [obj | {"status": "published"}],
            **counts,
        }
        (receipts / f"registry_handoff_ingestion_{run_id}.json").write_text(json.dumps(receipt))
        summary.append(
            {
                "dataset_id": dataset,
                "registry_commit": COMMIT,
                "manifest_sha256": manifest_sha,
                "run_id": run_id,
                "receipt_path": "/untrusted/old/machine/path",
                **counts,
            }
        )
        pins.append(
            {
                "dataset_id": dataset,
                "registry_commit": COMMIT,
                "objects": [{k: obj[k] for k in ("source_path", "sha256", "size_bytes")}],
            }
        )
        store.put_bytes(key, payload)
    config, batch = tmp_path / "sources.json", tmp_path / "summary.json"
    config.write_text(
        json.dumps(
            {"schema_version": 1, "registry_repository": "DiogoRibeiro7/data", "datasets": pins}
        )
    )
    batch.write_text(json.dumps({"operation": "gdp_resilience_ingestion", "datasets": summary}))
    return config, handoffs, batch, receipts, store


def test_receipt_identity_and_bronze_byte_checks(tmp_path: Path) -> None:
    config, handoffs, batch, receipts, store = _receipt_fixture(tmp_path)
    prepared = prepare_silver(config, handoffs, batch, receipts)
    assert len(prepared) == 4
    first = prepared[0]
    assert verified_files(first, store)["raw/source.json"].payload == b'{"value":100}\n'
    key = first.plan.objects[0].storage_key
    store.put_bytes(key, b"tampered")
    with pytest.raises(SilverError, match="Stored object integrity"):
        verified_files(first, store)
    path = receipts / f"registry_handoff_ingestion_{first.run_id}.json"
    receipt = json.loads(path.read_text())
    receipt["objects"][0]["storage_key"] = "untrusted/object"
    path.write_text(json.dumps(receipt))
    with pytest.raises(SilverError, match="differs from trusted handoff"):
        prepare_silver(config, handoffs, batch, receipts)


def test_parquet_preserves_value_null_flag_and_rejects_duplicates(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    rows = list(eurostat_rows(A10, COMMIT, "nama_10_a10", _raw("source.json", _cube())))
    path = tmp_path / "observations.parquet"
    connection = _connect()
    try:
        assert write_parquet(connection, rows, EUROSTAT_COLUMNS, EUROSTAT_KEY, path) == 4
        with duckdb.connect(":memory:") as reader:
            actual = reader.execute(
                "SELECT source_position, value, presence, status_flag FROM read_parquet(?) "
                "ORDER BY source_position",
                [str(path)],
            ).fetchall()
        assert actual == [
            (0, 0.0, "observed", None),
            (1, None, "explicit_null", "u"),
            (2, 1.25, "observed", None),
            (3, None, "absent", "p"),
        ]
        with pytest.raises(SilverError, match="Duplicate Silver"):
            write_parquet(
                connection,
                [*rows, rows[0]],
                EUROSTAT_COLUMNS,
                EUROSTAT_KEY,
                tmp_path / "duplicate.parquet",
            )
    finally:
        connection.close()
