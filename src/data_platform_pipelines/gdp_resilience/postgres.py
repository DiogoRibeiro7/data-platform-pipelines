"""Publish one complete, verified GDP Gold vintage into versioned PostgreSQL tables.

The canonical registry and local Parquet remain the provenance authorities.
Connection ownership and target selection belong to the operator.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, cast

from data_platform_pipelines.gdp_resilience.gold import MODELS, _models, fingerprint, prepare_gold
from data_platform_pipelines.gdp_resilience.silver import _read_document
from data_platform_pipelines.serving.postgres_service import _columns, _require_idle

if TYPE_CHECKING:
    from psycopg import Connection

SCHEMA = "dpl_gdp_v1"
WRITER = "dpl_curated_writer"
READER = "dpl_curated_reader"
LOCK_ID = 62600913001
SHA256 = re.compile(r"[0-9a-f]{64}")
PG_TYPES = {
    "VARCHAR": "text",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "DOUBLE": "double precision",
    "BOOLEAN": "boolean",
}
Scalar = str | int | float | bool | None
Row = tuple[Scalar, ...]


class PublicationError(ValueError):
    """The selected vintage, schema or persisted rows do not reconcile."""


@dataclass(frozen=True, slots=True)
class TableSpec:
    """Fixed v1 contract; SQL identifiers are never taken from receipt data."""

    name: str
    columns: tuple[tuple[str, str], ...]
    keys: tuple[str, ...]
    count: int

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(name for name, _ in self.columns)

    @property
    def primary_key(self) -> tuple[str, ...]:
        return ("vintage_sha256", *self.keys)


def _spec(name: str, keys: tuple[str, ...], fields: str) -> TableSpec:
    # Compact declarative contract corresponding to the verified Gold Parquet schema.
    columns = tuple((field.split(":")[0], field.split(":")[1]) for field in fields.split())
    return TableSpec(name, (*columns, ("vintage_sha256", "VARCHAR")), keys, MODELS[name][2])


TABLES = {
    "country_economy_year": _spec(
        "country_economy_year",
        ("country_iso3", "year"),
        """country_iso3:VARCHAR year:INTEGER nominal_gdp_usd:DOUBLE
        gdp_ppp_intl_dollars:DOUBLE real_gdp_2015_usd:DOUBLE population:DOUBLE
        agriculture_pct_gdp:DOUBLE industry_pct_gdp:DOUBLE manufacturing_pct_gdp:DOUBLE
        services_pct_gdp:DOUBLE indicators_observed:BIGINT indicators_explicit_null:BIGINT
        indicators_absent:BIGINT real_gdp_presence:VARCHAR population_presence:VARCHAR
        nominal_gdp_per_capita_usd:DOUBLE gdp_ppp_per_capita_intl_dollars:DOUBLE
        real_gdp_per_capita_2015_usd:DOUBLE nonmanufacturing_industry_pct_gdp:DOUBLE
        sector_sum_pct_gdp:DOUBLE unallocated_pct_gdp:DOUBLE hhi_three_broad_sectors:DOUBLE
        hhi_four_sectors:DOUBLE effective_three_sectors:DOUBLE effective_four_sectors:DOUBLE
        real_gdp_yoy_pct:DOUBLE real_gdp_per_capita_yoy_pct:DOUBLE""",
    ),
    "country_wealth_year": _spec(
        "country_wealth_year",
        ("country_iso3", "year"),
        """country_iso3:VARCHAR year:INTEGER real_wealth_pc_chained_2019_usd:DOUBLE
        produced_capital_pc:DOUBLE human_capital_pc:DOUBLE renewable_natural_capital_pc:DOUBLE
        nonrenewable_natural_capital_pc:DOUBLE foreign_assets_pc:DOUBLE
        foreign_liabilities_pc:DOUBLE
        wealth_presence:VARCHAR indicators_observed:BIGINT indicators_explicit_null:BIGINT
        indicators_absent:BIGINT wealth_unit:VARCHAR real_gdp_per_capita_2015_usd:DOUBLE
        real_gdp_per_capita_yoy_pct:DOUBLE real_wealth_per_capita_yoy_pct:DOUBLE
        bulgaria_1996_baseline_flag:BOOLEAN""",
    ),
    "eurostat_sector_year": _spec(
        "eurostat_sector_year",
        ("level", "geo", "sector", "year"),
        """level:VARCHAR geo:VARCHAR year:INTEGER sector:VARCHAR nominal_gva_million_eur:DOUBLE
        real_gva_clv2020_million_eur:DOUBLE nominal_presence:VARCHAR real_presence:VARCHAR
        nominal_flag:VARCHAR real_flag:VARCHAR total_nominal_gva_million_eur:DOUBLE
        partition_member:BOOLEAN hours_thousand:DOUBLE hours_presence:VARCHAR hours_flag:VARCHAR
        gva_share_pct:DOUBLE real_gva_per_hour_eur:DOUBLE real_gva_yoy_pct:DOUBLE
        productivity_yoy_pct:DOUBLE""",
    ),
    "eurostat_concentration_year": _spec(
        "eurostat_concentration_year",
        ("level", "geo", "year"),
        """level:VARCHAR geo:VARCHAR year:INTEGER expected_sectors:INTEGER partition_rows:BIGINT
        observed_sectors:BIGINT reported_total_gva:DOUBLE observed_sector_sum:DOUBLE
        residual_pct_total:DOUBLE complete_partition:BOOLEAN hhi:DOUBLE effective_sectors:DOUBLE""",
    ),
}


def _hash(value: object) -> str:
    if not isinstance(value, str) or not SHA256.fullmatch(value):
        raise PublicationError("Expected an exact SHA-256.")
    return value


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


@dataclass(frozen=True, slots=True)
class Artifact:
    """A Gold table resolved under the operator-selected local root."""

    spec: TableSpec
    path: Path
    sha256: str


@dataclass(frozen=True, slots=True)
class PublicationPlan:
    """Exact source vintage, model identity and expected local artifacts."""

    vintage: str
    receipt_sha256: str
    inputs: tuple[dict[str, Any], ...]
    sql_sha256: dict[str, str]
    attribution: tuple[dict[str, Any], ...]
    artifacts: tuple[Artifact, ...]


def prepare_publication(
    sources: Path,
    handoff_dir: Path,
    silver_receipt: Path,
    silver_root: Path,
    gold_receipt: Path,
    gold_root: Path,
    expected_vintage: str,
) -> PublicationPlan:
    """Bind the Gold receipt to the independent source pins and exact Silver receipt."""
    vintage = _hash(expected_vintage)
    plan = prepare_gold(sources, handoff_dir, silver_receipt, silver_root)
    raw, receipt = _read_document(gold_receipt)
    sql = {name: _digest(model.encode()) for name, model in _models().items()}
    inputs = tuple(
        {
            "table": item.table,
            "dataset_id": item.dataset_id,
            "registry_commit": item.registry_commit,
            "manifest_sha256": item.manifest_sha256,
            "sha256": item.sha256,
            "rows": item.rows,
        }
        for item in plan.inputs
    )
    if (
        receipt.get("pipeline_name") != "gdp_resilience_gold"
        or receipt.get("status") != "success"
        or receipt.get("schema_version") != 1
        or receipt.get("model_version") != 1
        or receipt.get("silver_model_version") != 1
        or receipt.get("vintage_sha256") != vintage
        or vintage != plan.vintage_sha256
        or receipt.get("silver_receipt_sha256") != plan.receipt_sha256
        or receipt.get("silver_run_id") != plan.silver_run_id
        or receipt.get("sql_sha256") != sql
        or receipt.get("inputs") != list(inputs)
        or receipt.get("source_attribution") != list(plan.attribution)
    ):
        raise PublicationError("Gold receipt differs from the verified source/model selection.")
    outputs = receipt.get("outputs")
    if not isinstance(outputs, list) or not all(isinstance(item, dict) for item in outputs):
        raise PublicationError("Invalid Gold output inventory.")
    by_table = {item["table"]: item for item in outputs}
    if set(by_table) != set(TABLES) or len(outputs) != len(TABLES):
        raise PublicationError("Incomplete or duplicated Gold table inventory.")
    root = gold_root.resolve()
    artifacts = []
    for name, spec in TABLES.items():
        item = by_table[name]
        if item.get("rows") != spec.count or item.get("status") not in {"published", "reused"}:
            raise PublicationError("Unexpected Gold output coverage.")
        path = root / "gdp-resilience" / "v1" / vintage / f"{name}.parquet"
        if not path.resolve().is_relative_to(root):
            raise PublicationError("Gold artifact escapes the selected local root.")
        artifacts.append(Artifact(spec, path, _hash(item.get("sha256"))))
    # Execution timestamps and Bronze run IDs must not change a publication vintage.
    attribution = tuple(
        {
            key: item[key]
            for key in (
                "dataset_id",
                "registry_commit",
                "source",
                "citation",
                "license_name",
                "license_url",
            )
        }
        for item in plan.attribution
    )
    return PublicationPlan(vintage, _digest(raw), inputs, sql, attribution, tuple(artifacts))


class _DuckReader(Protocol):
    def execute(self, query: str, parameters: list[object] | None = None) -> _DuckReader: ...
    def fetchall(self) -> list[tuple[Any, ...]]: ...
    def close(self) -> None: ...


def checked_rows(spec: TableSpec, rows: list[tuple[Any, ...]], vintage: str) -> tuple[Row, ...]:
    """Validate all scalar types, finite values, vintage and complete natural grain."""
    if len(rows) != spec.count:
        raise PublicationError(f"Unexpected row count: {spec.name}")
    positions = [spec.column_names.index(key) for key in spec.primary_key]
    result: dict[tuple[Any, ...], Row] = {}
    kinds = {"VARCHAR": str, "INTEGER": int, "BIGINT": int, "DOUBLE": float, "BOOLEAN": bool}
    for row in rows:
        if len(row) != len(spec.columns) or row[-1] != vintage:
            raise PublicationError("Row width or vintage mismatch.")
        for value, (_, kind) in zip(row, spec.columns, strict=True):
            if value is not None and type(value) is not kinds[kind]:
                raise PublicationError("Unexpected relational scalar type.")
            if isinstance(value, float) and not math.isfinite(value):
                raise PublicationError("Nonfinite Gold measure.")
            if isinstance(value, str) and "\x00" in value:
                raise PublicationError("Text contains an invalid PostgreSQL character.")
        key = tuple(row[i] for i in positions)
        if any(value is None for value in key) or key in result:
            raise PublicationError("Null or duplicate Gold natural key.")
        result[key] = row
    return tuple(result[key] for key in sorted(result))


def content_sha256(rows: tuple[Row, ...]) -> str:
    """Hash canonical ordered typed rows; normalize the sign of numerical zero."""
    hasher = hashlib.sha256()
    for row in rows:
        normalized = [0.0 if type(value) is float and value == 0 else value for value in row]
        hasher.update(_json(normalized) + b"\n")
    return hasher.hexdigest()


@dataclass(frozen=True, slots=True)
class VerifiedTable:
    """Fully validated source table, ready for parameterized COPY and read-back."""

    artifact: Artifact
    rows: tuple[Row, ...]
    content_sha256: str


def load_gold(plan: PublicationPlan) -> tuple[VerifiedTable, ...]:
    """Verify every file and type before opening a database connection."""
    duckdb = import_module("duckdb")
    connection = cast(_DuckReader, duckdb.connect(":memory:"))
    try:
        result = []
        for artifact in plan.artifacts:
            if fingerprint(artifact.path) != artifact.sha256:
                raise PublicationError("Gold artifact checksum differs from receipt.")
            schema = connection.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)", [str(artifact.path)]
            ).fetchall()
            if tuple((row[0], row[1]) for row in schema) != artifact.spec.columns:
                raise PublicationError("Gold artifact schema differs from v1 contract.")
            raw = connection.execute(
                "SELECT * FROM read_parquet(?) LIMIT ?",
                [str(artifact.path), artifact.spec.count + 1],
            ).fetchall()
            if fingerprint(artifact.path) != artifact.sha256:
                raise PublicationError("Gold artifact changed during read.")
            rows = checked_rows(artifact.spec, raw, plan.vintage)
            result.append(VerifiedTable(artifact, rows, content_sha256(rows)))
        return tuple(result)
    finally:
        connection.close()


def schema_statements() -> tuple[str, ...]:
    """The standalone v1 schema contract never edits the existing ONS migration."""
    statements = [
        f"CREATE SCHEMA {SCHEMA}",
        f"CREATE TABLE {SCHEMA}.schema_contract "
        "(version integer PRIMARY KEY, sha256 text NOT NULL)",
        f"CREATE TABLE {SCHEMA}.vintages (vintage_sha256 text PRIMARY KEY, "
        "identity jsonb NOT NULL, gold_receipt_sha256 text NOT NULL, "
        "accepted_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP)",
    ]
    for spec in TABLES.values():
        columns = ", ".join(
            f"{name} {PG_TYPES[kind]}{' NOT NULL' if name in spec.primary_key else ''}"
            for name, kind in spec.columns
        )
        statements.append(
            f"CREATE TABLE {SCHEMA}.{spec.name} ({columns}, "
            f"PRIMARY KEY ({', '.join(spec.primary_key)}), "
            f"FOREIGN KEY (vintage_sha256) REFERENCES {SCHEMA}.vintages(vintage_sha256))"
        )
    statements.extend(
        (
            f"REVOKE ALL ON SCHEMA {SCHEMA} FROM PUBLIC",
            f"GRANT USAGE ON SCHEMA {SCHEMA} TO {READER}, {WRITER}",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {SCHEMA} TO {READER}, {WRITER}",
            f"GRANT INSERT ON {SCHEMA}.vintages, "
            + ", ".join(f"{SCHEMA}.{name}" for name in TABLES)
            + f" TO {WRITER}",
        )
    )
    return tuple(statements)


def schema_sha256() -> str:
    """Fingerprint the exact immutable schema and grant definitions."""
    return _digest(_json(schema_statements()))


def _begin(connection: Connection[Any], *, readonly: bool) -> None:
    _require_idle(connection)
    connection.execute(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
        if readonly
        else "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ WRITE"
    )
    connection.execute("SET LOCAL search_path = pg_catalog, public")
    connection.execute("SET LOCAL statement_timeout = '60000ms'")
    connection.execute("SET LOCAL lock_timeout = '5000ms'")
    if not readonly:
        row = connection.execute("SELECT pg_try_advisory_xact_lock(%s)", (LOCK_ID,)).fetchone()
        if row != (True,):
            raise PublicationError("Another GDP publication operation is active.")


def _primary_key(connection: Connection[Any], relation: str) -> tuple[str, ...]:
    rows = connection.execute(
        "SELECT a.attname FROM pg_constraint c "
        "CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(num, ord) "
        "JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num "
        "WHERE c.conrelid=to_regclass(%s) AND c.contype='p' ORDER BY k.ord",
        (relation,),
    ).fetchall()
    return tuple(str(row[0]) for row in rows)


def verify_schema(connection: Connection[Any]) -> None:
    """Reject missing or incompatible schemas, trigger drift and unsafe group privileges."""
    contract = connection.execute(
        f"SELECT version, sha256 FROM {SCHEMA}.schema_contract ORDER BY version LIMIT 2"
    ).fetchall()
    if contract != [(1, schema_sha256())]:
        raise PublicationError("Unknown or edited GDP schema contract.")
    definitions = {
        "schema_contract": ([("version", "integer", True), ("sha256", "text", True)], ("version",)),
        "vintages": (
            [
                ("vintage_sha256", "text", True),
                ("identity", "jsonb", True),
                ("gold_receipt_sha256", "text", True),
                ("accepted_at", "timestamp with time zone", True),
            ],
            ("vintage_sha256",),
        ),
        **{
            spec.name: (
                [(name, PG_TYPES[kind], name in spec.primary_key) for name, kind in spec.columns],
                spec.primary_key,
            )
            for spec in TABLES.values()
        },
    }
    for table, (columns, keys) in definitions.items():
        relation = f"{SCHEMA}.{table}"
        if _columns(connection, relation) != columns or _primary_key(connection, relation) != keys:
            raise PublicationError(f"Incompatible GDP relation: {table}")
        trigger = connection.execute(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid=to_regclass(%s) AND NOT tgisinternal",
            (relation,),
        ).fetchone()
        if trigger != (0,):
            raise PublicationError("Unexpected GDP table trigger.")
        privileges = connection.execute(
            "SELECT has_table_privilege(%s,%s,'SELECT'), "
            "has_table_privilege(%s,%s,'INSERT,UPDATE,DELETE,TRUNCATE'), "
            "has_table_privilege(%s,%s,'SELECT'), has_table_privilege(%s,%s,'INSERT'), "
            "has_table_privilege(%s,%s,'UPDATE,DELETE,TRUNCATE')",
            (
                READER,
                relation,
                READER,
                relation,
                WRITER,
                relation,
                WRITER,
                relation,
                WRITER,
                relation,
            ),
        ).fetchone()
        if privileges != (True, False, True, table != "schema_contract", False):
            raise PublicationError("GDP reader/writer privilege contract differs.")
        if table in TABLES:
            fk = connection.execute(
                "SELECT count(*) FROM pg_constraint WHERE conrelid=to_regclass(%s) "
                "AND contype='f' AND confrelid=to_regclass(%s) AND convalidated",
                (relation, f"{SCHEMA}.vintages"),
            ).fetchone()
            if fk != (1,):
                raise PublicationError("GDP vintage foreign key missing.")


def initialize_schema(connection: Connection[Any]) -> dict[str, object]:
    """Explicit admin-only, additive initialization; never repair or drop objects."""
    _require_idle(connection)
    try:
        _begin(connection, readonly=False)
        row = connection.execute("SELECT to_regnamespace(%s)", (SCHEMA,)).fetchone()
        if row is None:
            raise PublicationError("Cannot determine schema existence.")
        created = row[0] is None
        if created:
            for statement in schema_statements():
                connection.execute(statement)
            connection.execute(
                f"INSERT INTO {SCHEMA}.schema_contract VALUES (%s, %s)", (1, schema_sha256())
            )
        verify_schema(connection)
        connection.commit()
        return {"operation": "initialize_schema", "schema": SCHEMA, "created": created}
    except BaseException:
        connection.rollback()
        raise


def _identity(
    plan: PublicationPlan, tables: tuple[VerifiedTable, ...], target_id: str
) -> dict[str, object]:
    return {
        "model_version": 1,
        "vintage_sha256": plan.vintage,
        "target_id": target_id,
        "schema_sha256": schema_sha256(),
        "inputs": list(plan.inputs),
        "sql_sha256": plan.sql_sha256,
        "source_attribution": list(plan.attribution),
        "tables": {
            item.artifact.spec.name: {
                "rows": len(item.rows),
                "parquet_sha256": item.artifact.sha256,
                "content_sha256": item.content_sha256,
            }
            for item in tables
        },
    }


def publish(
    connection: Connection[Any],
    plan: PublicationPlan,
    tables: tuple[VerifiedTable, ...],
    *,
    target_id: str,
    verify_only: bool,
    production: bool = False,
) -> dict[str, object]:
    """Atomically accept all four tables, or verify without changing any existing vintage.

    The caller owns an idle connection. A failed operation rolls back only this
    transaction; a lost connection around commit requires a fresh read-only check.
    """
    from psycopg.types.json import Jsonb

    if production:
        if target_id != "neon-prod-gdp":
            raise PublicationError("Select the explicit production GDP target.")
    elif not re.fullmatch(r"(?:local|neon-dev)-[a-z0-9][a-z0-9-]{0,62}", target_id):
        raise PublicationError("Select an explicit local or Neon development target label.")
    if tuple(item.artifact for item in tables) != plan.artifacts:
        raise PublicationError("Publication table inventory differs from plan.")
    _require_idle(connection)
    expected = _identity(plan, tables, target_id)
    try:
        _begin(connection, readonly=verify_only)
        verify_schema(connection)
        ledger = connection.execute(
            f"SELECT identity FROM {SCHEMA}.vintages WHERE vintage_sha256=%s",
            (plan.vintage,),
        ).fetchone()
        created = ledger is None
        if created and verify_only:
            raise PublicationError("Requested vintage is not accepted.")
        if ledger is not None and ledger[0] != expected:
            raise PublicationError("Existing accepted vintage identity differs; refusing repair.")
        if created:
            connection.execute(
                f"INSERT INTO {SCHEMA}.vintages(vintage_sha256, identity, gold_receipt_sha256) "
                "VALUES (%s,%s,%s)",
                (plan.vintage, Jsonb(expected), plan.receipt_sha256),
            )
            for item in tables:
                spec = item.artifact.spec
                with (
                    connection.cursor() as cursor,
                    cursor.copy(
                        f"COPY {SCHEMA}.{spec.name} ({', '.join(spec.column_names)}) FROM STDIN"
                    ) as copy,
                ):
                    for row in item.rows:
                        copy.write_row(row)

        # Compare every row of each table, not a sample or just aggregate counts.
        for item in tables:
            spec = item.artifact.spec
            actual = connection.execute(
                f"SELECT {', '.join(spec.column_names)} FROM {SCHEMA}.{spec.name} "
                "WHERE vintage_sha256=%s LIMIT %s",
                (plan.vintage, spec.count + 1),
            ).fetchall()
            rows = checked_rows(spec, actual, plan.vintage)
            if rows != item.rows or content_sha256(rows) != item.content_sha256:
                raise PublicationError(f"PostgreSQL read-back differs: {spec.name}")
        if verify_only:
            connection.rollback()
        else:
            connection.commit()
        return {
            "operation": "verify" if verify_only else "publish",
            "status": "verified" if verify_only else "accepted",
            "target_id": target_id,
            "vintage_sha256": plan.vintage,
            "created": created,
            "tables": expected["tables"],
        }
    except BaseException:
        connection.rollback()
        raise
