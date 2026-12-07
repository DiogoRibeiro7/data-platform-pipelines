"""Materialize immutable Silver Parquet tables from verified Bronze objects."""

from __future__ import annotations

import csv
import hashlib
import json
import re
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any, Protocol, cast
from uuid import uuid4

from data_platform_connectors.object_storage.local import BlobStore

from data_platform_pipelines.gdp_resilience.bronze import (
    REPOSITORY,
    prepare_batch,
    read_sources,
)
from data_platform_pipelines.gdp_resilience.decode import (
    A10,
    A64,
    CWON,
    EUROSTAT,
    WDI,
    RawFile,
    Row,
    SilverError,
    eurostat_rows,
    world_bank_rows,
)
from data_platform_pipelines.registry.handoff import HandoffPlan, parse_handoff

MODEL_VERSION = 1
NULL_MARKER = "__DPL_SILVER_NULL__"
WORLD_BANK_COLUMNS = (
    ("dataset_id", "VARCHAR"),
    ("registry_commit", "VARCHAR"),
    ("source_id", "VARCHAR"),
    ("indicator", "VARCHAR"),
    ("indicator_name", "VARCHAR"),
    ("country_iso3", "VARCHAR"),
    ("year", "INTEGER"),
    ("unit_code", "VARCHAR"),
    ("source_unit", "VARCHAR"),
    ("status_flag", "VARCHAR"),
    ("source_decimals", "INTEGER"),
    ("presence", "VARCHAR"),
    ("value", "DOUBLE"),
    ("source_path", "VARCHAR"),
    ("source_sha256", "VARCHAR"),
    ("source_position", "BIGINT"),
)
EUROSTAT_COLUMNS = (
    ("dataset_id", "VARCHAR"),
    ("registry_commit", "VARCHAR"),
    ("source_table", "VARCHAR"),
    ("frequency", "VARCHAR"),
    ("unit_code", "VARCHAR"),
    ("na_item", "VARCHAR"),
    ("nace_r2", "VARCHAR"),
    ("geo", "VARCHAR"),
    ("year", "INTEGER"),
    ("presence", "VARCHAR"),
    ("value", "DOUBLE"),
    ("status_flag", "VARCHAR"),
    ("source_path", "VARCHAR"),
    ("source_sha256", "VARCHAR"),
    ("source_position", "BIGINT"),
)
WORLD_BANK_KEY = "indicator, country_iso3, year"
EUROSTAT_KEY = "frequency, unit_code, na_item, nace_r2, geo, year"


@dataclass(frozen=True, slots=True)
class VerifiedInput:
    """A preflighted handoff and its matching successful Bronze receipt."""

    plan: HandoffPlan
    manifest_sha256: str
    receipt_sha256: str
    run_id: str


@dataclass(frozen=True, slots=True)
class SilverArtifact:
    """A single versioned typed table and its verified output identity."""

    dataset_id: str
    table: str
    path: Path
    rows: int
    sha256: str
    reused: bool


@dataclass(frozen=True, slots=True)
class SilverResult:
    """Successful model execution and durable lineage receipt."""

    outputs: tuple[SilverArtifact, ...]
    receipt_path: Path


class _Connection(Protocol):
    def execute(self, query: str, parameters: list[object] | None = None) -> _Connection: ...
    def fetchone(self) -> tuple[object, ...] | None: ...
    def close(self) -> None: ...


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _read_document(path: Path) -> tuple[bytes, dict[str, Any]]:
    """Read bounded metadata, never unbounded receipt paths supplied by a summary."""
    with path.open("rb") as stream:
        raw = stream.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024:
        raise SilverError("Metadata exceeds 1 MiB.")
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise SilverError("Expected a JSON document.")
    return raw, document


def prepare_silver(
    sources: Path, handoff_dir: Path, bronze_summary: Path, receipt_dir: Path
) -> tuple[VerifiedInput, ...]:
    """Bind all four receipts to complete independent source inventories, without I/O to storage."""
    prepared = prepare_batch(read_sources(sources), handoff_dir)
    _, summary = _read_document(bronze_summary)
    if summary.get("operation") != "gdp_resilience_ingestion":
        raise SilverError("Expected a successful Bronze batch summary.")
    entries = summary.get("datasets")
    if not isinstance(entries, list) or not all(isinstance(item, dict) for item in entries):
        raise SilverError("Invalid Bronze batch summary.")
    by_id = {item["dataset_id"]: item for item in entries}
    expected_ids = {WDI, CWON, A10, A64}
    if (
        len(entries) != len(expected_ids)
        or set(by_id) != expected_ids
        or {item.pin.dataset_id for item in prepared} != expected_ids
    ):
        raise SilverError("Require one successful receipt for each of the four snapshots.")

    result: list[VerifiedInput] = []
    for item in prepared:
        raw, document = _read_document(item.manifest_path)
        if _sha(raw) != item.manifest_sha256:
            raise SilverError("Handoff changed after preflight.")
        plan = parse_handoff(document)
        entry = by_id[plan.dataset_id]
        run_id = entry.get("run_id")
        if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
            raise SilverError("Invalid Bronze run ID.")
        # Construct the receipt location locally; archived summary paths can be
        # from a different machine and are not trusted filesystem instructions.
        path = receipt_dir / f"registry_handoff_ingestion_{run_id}.json"
        receipt_raw, receipt = _read_document(path)
        if (
            receipt.get("pipeline_name") != "registry_handoff_ingestion"
            or receipt.get("status") != "success"
            or receipt.get("manifest_version") != 1
            or receipt.get("run_id") != run_id
            or receipt.get("dataset_id") != plan.dataset_id
            or receipt.get("registry") != {"repository": REPOSITORY, "commit": plan.commit}
            or receipt.get("manifest_sha256") != item.manifest_sha256
            or entry.get("manifest_sha256") != item.manifest_sha256
            or entry.get("registry_commit") != plan.commit
        ):
            raise SilverError("Bronze receipt identity differs from trusted handoff.")
        objects = receipt.get("objects")
        if not isinstance(objects, list) or not all(isinstance(obj, dict) for obj in objects):
            raise SilverError("Invalid Bronze receipt object list.")
        actual = {obj["source_path"]: obj for obj in objects}
        if len(objects) != len(plan.objects) or set(actual) != {
            obj.source_path for obj in plan.objects
        }:
            raise SilverError("Bronze receipt object inventory is incomplete or duplicated.")
        total = 0
        published = 0
        for obj in plan.objects:
            record = actual[obj.source_path]
            if (
                record.get("sha256") != obj.sha256
                or record.get("size_bytes") != obj.size_bytes
                or record.get("source_uri") != obj.source_uri
                or record.get("storage_key") != obj.storage_key
                or record.get("role") != obj.role
                or record.get("format") != obj.format
                or record.get("status") not in {"published", "reused"}
                or obj.size_bytes is None
            ):
                raise SilverError("Bronze receipt object differs from trusted handoff.")
            total += obj.size_bytes
            published += int(record["status"] == "published")
        for record_summary in (entry, receipt):
            if (
                record_summary.get("bytes_verified") != total
                or record_summary.get("files_published") != published
                or record_summary.get("files_reused") != len(objects) - published
            ):
                raise SilverError("Bronze receipt totals do not reconcile.")
        result.append(VerifiedInput(plan, item.manifest_sha256, _sha(receipt_raw), run_id))
    return tuple(result)


def verified_files(source: VerifiedInput, store: BlobStore) -> dict[str, RawFile]:
    """Recheck every Bronze object, including non-modeled companion files."""
    result: dict[str, RawFile] = {}
    prefix = f"datasets/{source.plan.dataset_id}/"
    for obj in source.plan.objects:
        raw = store.get_bytes(obj.storage_key)
        if len(raw) != obj.size_bytes or _sha(raw) != obj.sha256:
            raise SilverError(f"Stored object integrity failure: {obj.source_path}")
        relative = obj.source_path.removeprefix(prefix)
        result[relative] = RawFile(obj.source_path, obj.sha256, raw)
    return result


def _connect() -> _Connection:
    """Load DuckDB lazily so other platform commands need no analytics extra."""
    module = import_module("duckdb")
    return cast(_Connection, module.connect(":memory:"))


def _count(connection: _Connection, query: str, parameters: list[object] | None = None) -> int:
    result = connection.execute(query, parameters).fetchone()
    if result is None or type(result[0]) is not int:
        raise SilverError("Silver quality query did not return a count.")
    return result[0]


def write_parquet(
    connection: _Connection,
    rows: Iterable[Row],
    columns: tuple[tuple[str, str], ...],
    grain: str,
    output: Path,
) -> int:
    """Stage an explicitly typed table; verify grain, null semantics and full round-trip."""
    csv_path = output.with_suffix(".csv")
    count = 0
    with csv_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow([name for name, _ in columns])
        for row in rows:
            if len(row) != len(columns) or NULL_MARKER in row:
                raise SilverError("Invalid Silver row shape or reserved null marker.")
            writer.writerow([NULL_MARKER if value is None else value for value in row])
            count += 1
    if count == 0:
        raise SilverError("Empty Silver output.")
    # Column names, types and grain originate only in fixed internal model
    # constants, never a provider response or CLI input. File paths are bound.
    schema = ", ".join(f"'{name}': '{kind}'" for name, kind in columns)
    connection.execute("DROP TABLE IF EXISTS silver_input")
    connection.execute(
        f"CREATE TEMP TABLE silver_input AS SELECT * FROM read_csv(?, "
        f"header=true, auto_detect=false, columns={{{schema}}}, "
        f"delim=',', nullstr='{NULL_MARKER}')",
        [str(csv_path)],
    )
    if _count(connection, "SELECT COUNT(*) FROM silver_input") != count:
        raise SilverError("Silver row conservation failed.")
    if _count(
        connection,
        f"SELECT COUNT(*) FROM (SELECT {grain} FROM silver_input "
        f"GROUP BY {grain} HAVING COUNT(*) > 1)",
    ):
        raise SilverError("Duplicate Silver observation grain.")
    if _count(
        connection,
        "SELECT COUNT(*) FROM silver_input "
        "WHERE presence IS NULL OR presence NOT IN ('observed', 'explicit_null', 'absent') "
        "OR (presence = 'observed') <> (value IS NOT NULL)",
    ):
        raise SilverError("Silver value and presence disagree.")
    connection.execute(
        f"COPY (SELECT * FROM silver_input ORDER BY {grain}) "
        "TO ? (FORMAT PARQUET, COMPRESSION zstd)",
        [str(output)],
    )
    if _count(connection, "SELECT COUNT(*) FROM read_parquet(?)", [str(output)]) != count:
        raise SilverError("Persisted Silver row conservation failed.")
    for difference in (
        "SELECT * FROM silver_input EXCEPT ALL SELECT * FROM read_parquet(?)",
        "SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM silver_input",
    ):
        if _count(connection, f"SELECT COUNT(*) FROM ({difference})", [str(output)]):
            raise SilverError("Persisted Silver rows differ from typed source rows.")
    return count


def curate_silver(
    prepared: tuple[VerifiedInput, ...], store: BlobStore, output_root: Path
) -> SilverResult:
    """Create six immutable tables, never publishing a partial success receipt."""
    # Complete byte verification precedes all output operations.
    inputs = [(source, verified_files(source, store)) for source in prepared]
    root = output_root.resolve()
    staging = root / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    pending: list[tuple[SilverArtifact, Path]] = []
    with tempfile.TemporaryDirectory(prefix="gdp-silver-", dir=staging) as directory:
        connection = _connect()
        try:
            connection.execute("SET threads=1")
            for source, files in inputs:
                plan = source.plan
                dataset, commit = plan.dataset_id, plan.commit
                tables: tuple[str, ...]
                if dataset in (WDI, CWON):
                    tables = ("wdi_observations" if dataset == WDI else "cwon_observations",)
                else:
                    tables = EUROSTAT[dataset]
                for table in tables:
                    path = Path(directory) / f"{table}.parquet"
                    columns: tuple[tuple[str, str], ...]
                    if dataset in (WDI, CWON):
                        rows = world_bank_rows(dataset, commit, files)
                        columns, grain = WORLD_BANK_COLUMNS, WORLD_BANK_KEY
                    else:
                        rows = eurostat_rows(dataset, commit, table, files[f"raw/{table}.json"])
                        columns, grain = EUROSTAT_COLUMNS, EUROSTAT_KEY
                    count = write_parquet(connection, rows, columns, grain, path)
                    destination = (
                        root
                        / "silver"
                        / "gdp-resilience"
                        / f"v{MODEL_VERSION}"
                        / dataset
                        / commit
                        / source.manifest_sha256
                        / f"{table}.parquet"
                    )
                    if not destination.resolve().is_relative_to(root):
                        raise SilverError("Silver destination escapes output root.")
                    digest = _sha(path.read_bytes())
                    pending.append(
                        (SilverArtifact(dataset, table, destination, count, digest, False), path)
                    )
        finally:
            connection.close()
        if len(pending) != 6:
            raise SilverError("Incomplete Silver table set.")
        # Preflight every existing destination before publishing any new output.
        for artifact, _ in pending:
            path = artifact.path
            if path.is_symlink() or (
                path.exists() and (not path.is_file() or _sha(path.read_bytes()) != artifact.sha256)
            ):
                raise SilverError("Existing immutable Silver output differs.")
        outputs: list[SilverArtifact] = []
        for artifact, staged in pending:
            path = artifact.path
            reused = path.exists()
            if not reused:
                path.parent.mkdir(parents=True, exist_ok=True)
                staged.replace(path)
            if _sha(path.read_bytes()) != artifact.sha256:
                raise SilverError("Published Silver output integrity failure.")
            outputs.append(
                SilverArtifact(
                    artifact.dataset_id,
                    artifact.table,
                    path,
                    artifact.rows,
                    artifact.sha256,
                    reused,
                )
            )

    run_id = uuid4().hex
    receipt = {
        "schema_version": 1,
        "pipeline_name": "gdp_resilience_silver",
        "status": "success",
        "model_version": MODEL_VERSION,
        "run_id": run_id,
        "created_at": datetime.now(UTC).isoformat(),
        "inputs": [
            {
                "dataset_id": source.plan.dataset_id,
                "registry_commit": source.plan.commit,
                "bronze_run_id": source.run_id,
                "bronze_receipt_sha256": source.receipt_sha256,
                "manifest_sha256": source.manifest_sha256,
                "objects_verified": len(source.plan.objects),
                "source": {
                    "publisher": source.plan.source_publisher,
                    "url": source.plan.source_url,
                    "snapshot": source.plan.source_snapshot,
                    "retrieved_at": source.plan.retrieved_at,
                },
                "citation": source.plan.citation,
                "license_name": source.plan.license_name,
                "license_url": source.plan.license_url,
            }
            for source in prepared
        ],
        "outputs": [
            {
                "dataset_id": artifact.dataset_id,
                "table": artifact.table,
                "path": str(artifact.path),
                "rows": artifact.rows,
                "sha256": artifact.sha256,
                "status": "reused" if artifact.reused else "published",
            }
            for artifact in outputs
        ],
    }
    directory_path = root / "manifests"
    directory_path.mkdir(parents=True, exist_ok=True)
    receipt_path = directory_path / f"gdp_resilience_silver_{run_id}.json"
    temporary = receipt_path.with_suffix(".tmp")
    try:
        temporary.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        temporary.replace(receipt_path)
    finally:
        temporary.unlink(missing_ok=True)
    return SilverResult(tuple(outputs), receipt_path)
