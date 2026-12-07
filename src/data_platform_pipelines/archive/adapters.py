"""Adapters from previously verified platform models into the common archive."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from data_platform_lakehouse.archive.catalogue import (
    MAX_ARTIFACT,
    Candidate,
    ResearchDataError,
    canonical,
    hash_value,
    parse_manifest,
    read_file,
    sha256,
)

from data_platform_pipelines.archive.definitions import DEFINITIONS, ONS, Definition, columns
from data_platform_pipelines.gdp_resilience.deploy import Inputs, selected_publication
from data_platform_pipelines.gdp_resilience.gold import load_silver, prepare_gold
from data_platform_pipelines.gdp_resilience.postgres import load_gold
from data_platform_pipelines.gdp_resilience.silver import _connect


def candidate(
    definition: Definition, path: Path, expected_sha: str, expected_rows: int
) -> Candidate:
    """Check exact schema, row count, natural grain, finite values and grid coverage."""
    payload = read_file(path, MAX_ARTIFACT)
    if sha256(payload) != hash_value(expected_sha):
        raise ResearchDataError("Source Parquet checksum differs from its verified receipt.")
    from importlib import import_module
    from typing import Protocol, cast

    class _Inspection(Protocol):
        def execute(self, query: str, parameters: list[object] | None = None) -> _Inspection: ...
        def fetchone(self) -> tuple[Any, ...] | None: ...
        def fetchall(self) -> list[tuple[Any, ...]]: ...
        def close(self) -> None: ...

    connection = cast(_Inspection, import_module("duckdb").connect(":memory:"))
    # Names are constants from the installed model definitions, never user SQL.
    try:
        connection.execute(
            "CREATE TEMP TABLE candidate AS SELECT * FROM read_parquet(?)", [str(path)]
        )
        fields = connection.execute("DESCRIBE candidate").fetchall()
        if tuple((row[0], row[1]) for row in fields) != definition.columns:
            raise ResearchDataError("Unexpected analytical column names or types.")
        grain = ", ".join(definition.grain)
        null_key = " OR ".join(f"{name} IS NULL" for name in definition.grain)
        key_count = connection.execute(
            f"SELECT count(*) FROM (SELECT {grain} FROM candidate "
            f"GROUP BY {grain} HAVING count(*) > 1 OR {null_key})"
        ).fetchone()
        if key_count != (0,):
            raise ResearchDataError("Null or duplicated analytical natural grain.")
        finite = [
            f"({name} IS NOT NULL AND NOT isfinite({name}))"
            for name, kind in definition.columns
            if kind == "DOUBLE"
        ]
        if finite and connection.execute(
            "SELECT count(*) FROM candidate WHERE " + " OR ".join(finite)
        ).fetchone() != (0,):
            raise ResearchDataError("Analytical table contains nonfinite measurements.")
        year = definition.year_column
        geo = definition.geography_column
        coverage = connection.execute(
            f"SELECT count(*), min({year}), max({year}), "
            f"list(DISTINCT {geo} ORDER BY {geo}) FROM candidate"
        ).fetchone()
        if coverage is None or coverage[0] != expected_rows:
            raise ResearchDataError("Analytical table row count differs from receipt.")
        if connection.execute(
            f"SELECT count(*) FROM candidate WHERE {geo} IS NULL OR {year} IS NULL"
        ).fetchone() != (0,):
            raise ResearchDataError("Analytical table lacks grid dimensions.")
    finally:
        connection.close()
    if read_file(path, MAX_ARTIFACT) != payload:
        raise ResearchDataError("Analytical file changed during verification.")
    metadata = {
        "dataset_id": definition.dataset_id,
        "parquet_sha256": expected_sha,
        "size_bytes": len(payload),
        "rows": expected_rows,
        "first_year": coverage[1],
        "last_year": coverage[2],
        "geographies": coverage[3] or [],
        "columns": columns(definition),
        "grain": list(definition.grain),
    }
    return Candidate(metadata, path)


def _bundle(
    family: str,
    vintage: str,
    sources: list[dict[str, Any]],
    sql_sha256: dict[str, str],
    candidates: list[Candidate],
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Construct a deterministic manifest, independent of receipt run IDs or file paths."""
    ordered = tuple(sorted(candidates, key=lambda item: item.metadata["dataset_id"]))
    manifest = {
        "schema_version": 1,
        "family": family,
        "vintage_sha256": vintage,
        "sources": sorted(sources, key=lambda item: item["dataset_id"]),
        "sql_sha256": sql_sha256,
        "tables": [item.metadata for item in ordered],
    }
    raw = canonical(manifest)
    parse_manifest(raw, sha256(raw))
    return manifest, ordered


def from_gdp(
    inputs: Inputs, prepared_receipt: Path, vintage: str
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Reuse the deployment and curation validators for all ten GDP artifacts."""
    plan, receipt = selected_publication(inputs, prepared_receipt, vintage)
    tables = load_gold(plan)
    actual = {
        item.artifact.spec.name: {
            "rows": len(item.rows),
            "parquet_sha256": item.artifact.sha256,
            "content_sha256": item.content_sha256,
        }
        for item in tables
    }
    if receipt["tables"] != actual:
        raise ResearchDataError("Prepared Gold evidence differs from verified files.")
    # selected_publication already validated these receipt names and hashes.
    silver = prepare_gold(
        inputs.sources,
        inputs.handoff_dir,
        inputs.manifests / receipt["silver_receipt"],
        inputs.root / "silver",
    )
    if silver.vintage_sha256 != vintage:
        raise ResearchDataError("Silver evidence differs from the selected Gold vintage.")
    connection = _connect()
    try:
        for item in silver.inputs:
            load_silver(connection, item)
    finally:
        connection.close()
    pins = inputs.preflight()
    sources = []
    for attribution in plan.attribution:
        (match,) = [item for item in pins if item.pin.dataset_id == attribution["dataset_id"]]
        sources.append(
            {
                **attribution,
                "manifest_sha256": match.manifest_sha256,
                "objects": [
                    {"path": item.source_path, "sha256": item.sha256}
                    for item in sorted(match.pin.objects, key=lambda obj: obj.source_path)
                ],
            }
        )
    candidates = [
        candidate(DEFINITIONS[f"gdp-resilience.{item.table}"], item.path, item.sha256, item.rows)
        for item in silver.inputs
    ]
    candidates.extend(
        candidate(
            DEFINITIONS[f"gdp-resilience.{item.artifact.spec.name}"],
            item.artifact.path,
            item.artifact.sha256,
            len(item.rows),
        )
        for item in tables
    )
    return _bundle("gdp-resilience", plan.vintage, sources, plan.sql_sha256, candidates)


def from_ons(
    root: Path,
    registry_commit: str,
    source_sha256: str,
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Adapt an exact ONS v1 curation vintage using its established validation gate."""
    # The ONS catalog imports the optional analytics extra; keep metadata discovery inert.
    from data_platform_pipelines.ons_pay.catalog import CuratedCatalog, VintageKey

    catalog = CuratedCatalog(root)
    key = VintageKey(1, registry_commit, hash_value(source_sha256))
    vintage = catalog.get_vintage(key)
    catalog.verify_vintage_tables(vintage)
    stable = {
        "dataset_id": ONS,
        "model_version": key.model_version,
        "registry_commit": key.registry_commit,
        "source_sha256": key.source_sha256,
    }
    identity = sha256(canonical(stable))
    sources = [
        {
            "dataset_id": ONS,
            "registry_commit": key.registry_commit,
            "manifest_sha256": vintage.manifest_sha256,
            "source": {
                "publisher": vintage.source_publisher,
                "url": vintage.source_url,
                "snapshot": vintage.source_snapshot,
                "retrieved_at": vintage.source_retrieved_at,
            },
            "citation": vintage.citation,
            "license_name": vintage.license_name,
            "license_url": vintage.license_url,
            "objects": [
                {
                    "path": f"datasets/{ONS}/raw/gross-median-weekly-pay.csv",
                    "sha256": key.source_sha256,
                }
            ],
        }
    ]
    candidates = [
        candidate(DEFINITIONS[f"ons-pay.{name}"], artifact.path, artifact.sha256, artifact.rows)
        for name, artifact in vintage.artifacts.items()
    ]
    # Historical ONS receipts bind the model version, not a per-SQL-file hash.
    return _bundle("ons-pay", identity, sources, {}, candidates)
