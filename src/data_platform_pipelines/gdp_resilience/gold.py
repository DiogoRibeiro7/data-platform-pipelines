"""Build reusable Gold tables from an explicitly selected successful Silver vintage."""

from __future__ import annotations

import hashlib
import json
import re
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import resources
from pathlib import Path
from typing import Any
from uuid import uuid4

from data_platform_pipelines.gdp_resilience.bronze import prepare_batch, read_sources
from data_platform_pipelines.gdp_resilience.decode import A10, A64, CWON, WDI
from data_platform_pipelines.gdp_resilience.silver import (
    EUROSTAT_COLUMNS,
    EUROSTAT_KEY,
    WORLD_BANK_COLUMNS,
    WORLD_BANK_KEY,
    _connect,
    _Connection,
    _count,
    _read_document,
)

MODEL_VERSION = 1
SILVER_VERSION = 1
HASH = re.compile(r"[0-9a-f]{64}")
TABLE_DATASET = {
    "wdi_observations": WDI,
    "cwon_observations": CWON,
    "nama_10_a10": A10,
    "nama_10_a10_e": A10,
    "nama_10_a64": A64,
    "nama_10_a64_e": A64,
}
MODELS = {
    "country_economy_year": ("gdp_gold_country_economy.sql", "country_iso3, year", 1023),
    "country_wealth_year": ("gdp_gold_country_wealth.sql", "country_iso3, year", 858),
    "eurostat_sector_year": ("gdp_gold_eurostat_sector.sql", "level, geo, sector, year", 31248),
    "eurostat_concentration_year": (
        "gdp_gold_eurostat_concentration.sql",
        "level, geo, year",
        1736,
    ),
}
SILVER_COUNTS = {
    "wdi_observations": 8184,
    "cwon_observations": 6006,
    "nama_10_a10": 34224,
    "nama_10_a10_e": 32736,
    "nama_10_a64": 208320,
    "nama_10_a64_e": 41664,
}


class GoldError(ValueError):
    """Invalid Silver lineage, incomplete Gold grain, or immutable output drift."""


@dataclass(frozen=True, slots=True)
class GoldInput:
    """One trusted Silver artifact with its source and physical identity."""

    table: str
    dataset_id: str
    registry_commit: str
    manifest_sha256: str
    sha256: str
    rows: int
    path: Path
    raw_pins: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class GoldPlan:
    """An explicit input vintage, independent of receipt creation time."""

    inputs: tuple[GoldInput, ...]
    vintage_sha256: str
    receipt_sha256: str
    silver_run_id: str
    attribution: tuple[dict[str, Any], ...]


def digest(raw: bytes) -> str:
    """Return SHA-256 without normalizing the input bytes."""
    return hashlib.sha256(raw).hexdigest()


def fingerprint(path: Path) -> str:
    """Hash a regular file in bounded chunks."""
    if path.is_symlink() or not path.is_file():
        raise GoldError("Expected a regular immutable artifact.")
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest()


def _hash(value: object) -> str:
    if not isinstance(value, str) or HASH.fullmatch(value) is None:
        raise GoldError("Invalid SHA-256 identity.")
    return value


def prepare_gold(
    sources: Path, handoff_dir: Path, silver_receipt: Path, silver_root: Path
) -> GoldPlan:
    """Validate metadata and rebuild local paths without trusting receipt path strings."""
    prepared = prepare_batch(read_sources(sources), handoff_dir)
    pins = {item.pin.dataset_id: item for item in prepared}
    if set(pins) != set(TABLE_DATASET.values()):
        raise GoldError("Expected the four reviewed source inventories.")
    raw, receipt = _read_document(silver_receipt)
    if (
        receipt.get("pipeline_name") != "gdp_resilience_silver"
        or receipt.get("status") != "success"
        or receipt.get("schema_version") != 1
        or receipt.get("model_version") != SILVER_VERSION
    ):
        raise GoldError("Expected a successful Silver v1 receipt.")
    run = receipt.get("run_id")
    if not isinstance(run, str) or re.fullmatch(r"[0-9a-f]{32}", run) is None:
        raise GoldError("Invalid Silver run ID.")
    inputs = receipt["inputs"]
    outputs = receipt["outputs"]
    if not isinstance(inputs, list) or not isinstance(outputs, list):
        raise GoldError("Invalid Silver receipt inventory.")
    by_id = {item["dataset_id"]: item for item in inputs}
    by_table = {item["table"]: item for item in outputs}
    if (
        len(inputs) != len(pins)
        or set(by_id) != set(pins)
        or len(outputs) != len(TABLE_DATASET)
        or set(by_table) != set(TABLE_DATASET)
    ):
        raise GoldError("Missing or duplicate Silver input/output identities.")
    for dataset, pin in pins.items():
        entry = by_id[dataset]
        if (
            entry["registry_commit"] != pin.pin.commit
            or entry["manifest_sha256"] != pin.manifest_sha256
            or entry["objects_verified"] != len(pin.pin.objects)
        ):
            raise GoldError("Silver receipt differs from independent source pins.")
        _hash(entry["bronze_receipt_sha256"])

    result = []
    identities = []
    root = silver_root.resolve()
    for table, dataset in sorted(TABLE_DATASET.items()):
        pin, output = pins[dataset], by_table[table]
        sha = _hash(output["sha256"])
        if (
            output["dataset_id"] != dataset
            or output["status"] not in {"published", "reused"}
            or type(output["rows"]) is not int
            or output["rows"] != SILVER_COUNTS[table]
        ):
            raise GoldError("Invalid Silver table identity or coverage.")
        path = (
            root
            / "gdp-resilience"
            / f"v{SILVER_VERSION}"
            / dataset
            / pin.pin.commit
            / pin.manifest_sha256
            / f"{table}.parquet"
        )
        if not path.resolve().is_relative_to(root):
            raise GoldError("Silver artifact escapes the selected root.")
        raw_pins = tuple((obj.source_path, obj.sha256) for obj in pin.pin.objects)
        result.append(
            GoldInput(
                table,
                dataset,
                pin.pin.commit,
                pin.manifest_sha256,
                sha,
                output["rows"],
                path,
                raw_pins,
            )
        )
        identities.append(
            {
                "table": table,
                "dataset_id": dataset,
                "registry_commit": pin.pin.commit,
                "manifest_sha256": pin.manifest_sha256,
                "sha256": sha,
            }
        )
    identity = {"silver_version": SILVER_VERSION, "inputs": identities}
    return GoldPlan(
        tuple(result),
        digest(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()),
        digest(raw),
        run,
        tuple(by_id[key] for key in sorted(by_id)),
    )


def load_silver(connection: _Connection, item: GoldInput) -> None:
    """Read an immutable table, verify row count, grain and every source lineage pair."""
    if fingerprint(item.path) != item.sha256:
        raise GoldError(f"Silver checksum mismatch: {item.table}")
    # Identifiers come solely from the validated fixed table inventory.
    if item.table not in TABLE_DATASET:
        raise GoldError("Unknown Silver table.")
    connection.execute(
        f"CREATE TEMP TABLE {item.table} AS SELECT * FROM read_parquet(?)", [str(item.path)]
    )
    if fingerprint(item.path) != item.sha256:
        raise GoldError(f"Silver artifact changed during read: {item.table}")
    if _count(connection, f"SELECT count(*) FROM {item.table}") != item.rows:
        raise GoldError("Silver row count differs from receipt.")
    world_bank = item.table in ("wdi_observations", "cwon_observations")
    columns = WORLD_BANK_COLUMNS if world_bank else EUROSTAT_COLUMNS
    grain = WORLD_BANK_KEY if world_bank else EUROSTAT_KEY
    # Binding each expected field detects missing fields; check types on the
    # nonempty input with typeof, which is defined even for null values.
    types = ", ".join(f"typeof({name})" for name, _ in columns)
    actual = connection.execute(f"SELECT {types} FROM {item.table} LIMIT 1").fetchone()
    if actual != tuple(kind for _, kind in columns):
        raise GoldError("Unexpected Silver column types.")
    if _count(
        connection,
        f"SELECT count(*) FROM (SELECT {grain} FROM {item.table} "
        f"GROUP BY {grain} HAVING count(*) > 1)",
    ):
        raise GoldError("Duplicate Silver observation grain.")
    if _count(
        connection,
        f"SELECT count(*) FROM {item.table} WHERE dataset_id IS DISTINCT FROM ? "
        "OR registry_commit IS DISTINCT FROM ? OR presence IS NULL "
        "OR presence NOT IN ('observed', 'explicit_null', 'absent') "
        "OR (presence = 'observed') <> (value IS NOT NULL) "
        "OR (value IS NOT NULL AND NOT isfinite(value))",
        [item.dataset_id, item.registry_commit],
    ):
        raise GoldError("Silver row identity or presence is invalid.")
    connection.execute("CREATE OR REPLACE TEMP TABLE raw_pins(path VARCHAR, sha VARCHAR)")
    for path, sha in item.raw_pins:
        connection.execute("INSERT INTO raw_pins VALUES (?, ?)", [path, sha])
    if _count(
        connection,
        f"SELECT count(*) FROM {item.table} s LEFT JOIN raw_pins p "
        "ON s.source_path=p.path AND s.source_sha256=p.sha WHERE p.path IS NULL",
    ):
        raise GoldError("Silver row source lineage differs from canonical inventory.")


def _models() -> dict[str, str]:
    return {
        table: resources.files("data_platform_pipelines.gdp_resilience")
        .joinpath("sql", spec[0])
        .read_text(encoding="utf-8")
        for table, spec in MODELS.items()
    }


def materialize_gold(plan: GoldPlan, output_root: Path) -> dict[str, Any]:
    """Stage four typed SQL results, verify all output bytes, then publish a receipt."""
    root = output_root.resolve()
    # Read and verify all Silver tables before creating the destination.
    connection = _connect()
    try:
        connection.execute("SET threads=1")
        for item in plan.inputs:
            load_silver(connection, item)
        models = _models()
        for table, sql in models.items():
            connection.execute(f"CREATE TEMP TABLE {table} AS {sql}")
            _, grain, expected_rows = MODELS[table]
            if _count(connection, f"SELECT count(*) FROM {table}") != expected_rows:
                raise GoldError(f"Unexpected Gold coverage: {table}")
            if _count(
                connection,
                f"SELECT count(*) FROM (SELECT {grain} FROM {table} "
                f"GROUP BY {grain} HAVING count(*) > 1)",
            ):
                raise GoldError(f"Duplicate Gold grain: {table}")
        staging = root / "staging"
        staging.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="gdp-gold-", dir=staging) as directory:
            pending = []
            for table, (_, grain, rows) in MODELS.items():
                scratch = Path(directory) / f"{table}.parquet"
                # The per-row input vintage fingerprint also travels with the table.
                connection.execute(
                    f"COPY (SELECT *, CAST(? AS VARCHAR) AS vintage_sha256 "
                    f"FROM {table} ORDER BY {grain}) TO ? (FORMAT PARQUET, COMPRESSION zstd)",
                    [plan.vintage_sha256, str(scratch)],
                )
                if (
                    _count(connection, "SELECT count(*) FROM read_parquet(?)", [str(scratch)])
                    != rows
                ):
                    raise GoldError("Gold Parquet row count differs.")
                # Round-trip equality, not just row totals.
                for difference in (
                    f"SELECT * FROM {table} EXCEPT ALL "
                    "SELECT * EXCLUDE (vintage_sha256) FROM read_parquet(?)",
                    "SELECT * EXCLUDE (vintage_sha256) FROM read_parquet(?) "
                    f"EXCEPT ALL SELECT * FROM {table}",
                ):
                    if _count(connection, f"SELECT count(*) FROM ({difference})", [str(scratch)]):
                        raise GoldError("Gold Parquet round-trip failed.")
                destination = (
                    root
                    / "gold"
                    / "gdp-resilience"
                    / f"v{MODEL_VERSION}"
                    / plan.vintage_sha256
                    / f"{table}.parquet"
                )
                if not destination.resolve().is_relative_to(root):
                    raise GoldError("Gold destination escapes output root.")
                pending.append((table, rows, scratch, destination, fingerprint(scratch)))
            for _, _, _, path, sha in pending:
                if path.is_symlink() or (path.exists() and fingerprint(path) != sha):
                    raise GoldError("Existing immutable Gold artifact differs.")
            outputs = []
            for table, rows, scratch, path, sha in pending:
                reused = path.exists()
                if not reused:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    scratch.replace(path)
                if fingerprint(path) != sha:
                    raise GoldError("Published Gold checksum mismatch.")
                outputs.append(
                    {
                        "table": table,
                        "rows": rows,
                        "path": str(path),
                        "sha256": sha,
                        "status": "reused" if reused else "published",
                    }
                )
    finally:
        connection.close()
    run = uuid4().hex
    receipt = {
        "schema_version": 1,
        "pipeline_name": "gdp_resilience_gold",
        "status": "success",
        "model_version": MODEL_VERSION,
        "run_id": run,
        "created_at": datetime.now(UTC).isoformat(),
        "vintage_sha256": plan.vintage_sha256,
        "silver_model_version": SILVER_VERSION,
        "silver_receipt_sha256": plan.receipt_sha256,
        "silver_run_id": plan.silver_run_id,
        "sql_sha256": {table: digest(sql.encode()) for table, sql in models.items()},
        "source_attribution": list(plan.attribution),
        "inputs": [
            {
                "table": item.table,
                "dataset_id": item.dataset_id,
                "registry_commit": item.registry_commit,
                "manifest_sha256": item.manifest_sha256,
                "sha256": item.sha256,
                "rows": item.rows,
            }
            for item in plan.inputs
        ],
        "outputs": outputs,
    }
    directory_path = root / "manifests"
    directory_path.mkdir(parents=True, exist_ok=True)
    receipt_path = directory_path / f"gdp_resilience_gold_{run}.json"
    temporary = receipt_path.with_suffix(".tmp")
    try:
        temporary.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        temporary.replace(receipt_path)
    finally:
        temporary.unlink(missing_ok=True)
    return {
        "operation": "gdp_resilience_gold",
        "vintage_sha256": plan.vintage_sha256,
        "outputs": outputs,
        "receipt_path": str(receipt_path),
    }
