"""Operator-controlled GDP deployment: prepare immutable files, then publish and verify.

This composes existing tested ingestion, curation, publication and reader
contracts. It never provisions infrastructure or falls back to production DSNs.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from data_platform_connectors.object_storage.local import BlobStore, LocalBlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore

from data_platform_pipelines.gdp_resilience.bronze import (
    PreparedSource,
    execute_batch,
    prepare_batch,
    read_sources,
)
from data_platform_pipelines.gdp_resilience.decode import A10, A64, CWON, WDI
from data_platform_pipelines.gdp_resilience.gold import fingerprint, materialize_gold, prepare_gold
from data_platform_pipelines.gdp_resilience.postgres import (
    SCHEMA,
    TABLES,
    WRITER,
    PublicationPlan,
    _begin,
    initialize_schema,
    load_gold,
    prepare_publication,
    publish,
    verify_schema,
)
from data_platform_pipelines.gdp_resilience.reader import GDPReader, require_reader
from data_platform_pipelines.gdp_resilience.silver import (
    _read_document,
    curate_silver,
    prepare_silver,
)

COUNTS = {WDI: 25, CWON: 16, A10: 7, A64: 5}
TOTAL_BYTES = 8_518_600
R2_PREFIX = "research/raw"
R2_ENDPOINT = re.compile(r"https://[0-9a-f]{32}(?:\.(?:eu|us))?\.r2\.cloudflarestorage\.com")


class DeploymentError(ValueError):
    """The selected deployment inputs or target fail the operator contract."""


@dataclass(frozen=True, slots=True)
class Inputs:
    """Explicit local source contract and durable native-filesystem workspace."""

    sources: Path
    handoff_dir: Path
    root: Path

    @property
    def manifests(self) -> Path:
        return self.root / "manifests"

    def preflight(self) -> tuple[PreparedSource, ...]:
        """Validate all 53 independently pinned objects without constructing storage."""
        prepared = prepare_batch(read_sources(self.sources), self.handoff_dir)
        counts = {item.pin.dataset_id: len(item.pin.objects) for item in prepared}
        size = sum(obj.size_bytes for item in prepared for obj in item.pin.objects)
        if counts != COUNTS or size != TOTAL_BYTES:
            raise DeploymentError("Unexpected GDP source scope.")
        return prepared


@dataclass(frozen=True, slots=True)
class StorageTarget:
    """A local test store or an explicitly reviewed private R2 bucket."""

    backend: str
    object_root: Path
    bucket: str | None = None
    endpoint: str | None = None

    def describe(self) -> dict[str, object]:
        """Validate destination identity without credentials, network or filesystem writes."""
        if self.backend == "local":
            if self.bucket is not None or self.endpoint is not None:
                raise DeploymentError("R2 settings require --backend r2.")
            return {"backend": "local", "object_root": str(self.object_root.resolve())}
        if (
            self.backend != "r2"
            or self.bucket is None
            or re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", self.bucket) is None
            or self.endpoint is None
            or R2_ENDPOINT.fullmatch(self.endpoint) is None
        ):
            raise DeploymentError(
                "Select an explicit private R2 bucket and HTTPS account endpoint."
            )
        return {
            "backend": "r2",
            "bucket": self.bucket,
            "endpoint": self.endpoint,
            "key_prefix": R2_PREFIX,
        }

    def store(self, environ: Mapping[str, str]) -> BlobStore:
        """Construct only the approved target; no ambient AWS credential fallback."""
        self.describe()
        if self.backend == "local":
            return LocalBlobStore(self.object_root)
        key = environ.get("AWS_ACCESS_KEY_ID")
        secret = environ.get("AWS_SECRET_ACCESS_KEY")
        if not key or not secret or environ.get("AWS_SESSION_TOKEN"):
            raise DeploymentError("Supply the bucket-scoped R2 key pair in the local environment.")
        assert self.bucket is not None and self.endpoint is not None
        return S3BlobStore.from_boto3(
            bucket=self.bucket,
            endpoint_url=self.endpoint,
            region_name="auto",
            access_key_id=key,
            secret_access_key=secret,
            key_prefix=R2_PREFIX,
        )


def _record(directory: Path, label: str, payload: dict[str, Any]) -> Path:
    """Publish a new, never-reused receipt filename after a complete stage."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"gdp_deploy_{label}_{uuid4().hex}.json"
    temporary = path.with_suffix(".tmp")
    try:
        temporary.write_text(
            json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
    return path


def preview_sources(inputs: Inputs, target: StorageTarget) -> dict[str, object]:
    """Metadata-only preparation plan."""
    prepared = inputs.preflight()
    return {
        "operation": "plan",
        "writes": False,
        "storage": target.describe(),
        "objects": sum(len(item.pin.objects) for item in prepared),
        "bytes": TOTAL_BYTES,
        "handoffs": {item.pin.dataset_id: item.manifest_sha256 for item in prepared},
    }


def _check_bronze(results: list[dict[str, Any]], *, replay: bool) -> None:
    if len(results) != len(COUNTS) or {row["dataset_id"] for row in results} != set(COUNTS):
        raise DeploymentError("Incomplete Bronze results.")
    if sum(row["bytes_verified"] for row in results) != TOTAL_BYTES:
        raise DeploymentError("Bronze byte totals differ.")
    for row in results:
        expected = COUNTS[row["dataset_id"]]
        if row["files_published"] + row["files_reused"] != expected or (
            replay and (row["files_published"] != 0 or row["files_reused"] != expected)
        ):
            raise DeploymentError("Bronze replay did not reuse every verified object.")


def prepare_deployment(
    inputs: Inputs, target: StorageTarget, environ: Mapping[str, str]
) -> dict[str, Any]:
    """Explicitly ingest and replay Bronze, then create verified Silver and Gold locally."""
    source_digest = fingerprint(inputs.sources)
    plan = preview_sources(inputs, target)
    prepared = inputs.preflight()
    if plan["handoffs"] != {item.pin.dataset_id: item.manifest_sha256 for item in prepared}:
        raise DeploymentError("Handoffs changed during preflight.")
    if fingerprint(inputs.sources) != source_digest:
        raise DeploymentError("Source inventory changed during preflight.")
    store = target.store(environ)
    first = execute_batch(prepared, store, inputs.manifests)
    _check_bronze(first, replay=False)
    first_path = _record(
        inputs.manifests,
        "bronze_first",
        {"operation": "gdp_resilience_ingestion", "datasets": first},
    )
    replay = execute_batch(prepared, store, inputs.manifests)
    _check_bronze(replay, replay=True)
    replay_path = _record(
        inputs.manifests,
        "bronze_replay",
        {"operation": "gdp_resilience_ingestion", "datasets": replay},
    )
    silver = curate_silver(
        prepare_silver(inputs.sources, inputs.handoff_dir, replay_path, inputs.manifests),
        store,
        inputs.root,
    )
    gold_plan = prepare_gold(
        inputs.sources, inputs.handoff_dir, silver.receipt_path, inputs.root / "silver"
    )
    gold = materialize_gold(gold_plan, inputs.root)
    gold_receipt = Path(gold["receipt_path"])
    publication = prepare_publication(
        inputs.sources,
        inputs.handoff_dir,
        silver.receipt_path,
        inputs.root / "silver",
        gold_receipt,
        inputs.root / "gold",
        gold_plan.vintage_sha256,
    )
    tables = load_gold(publication)
    if fingerprint(inputs.sources) != source_digest:
        raise DeploymentError("Source inventory changed during preparation.")
    receipt: dict[str, Any] = {
        "schema_version": 1,
        "status": "prepared",
        "created_at": datetime.now(UTC).isoformat(),
        "storage": plan["storage"],
        "source_inventory_sha256": source_digest,
        "handoffs": plan["handoffs"],
        "vintage_sha256": publication.vintage,
        "bronze_first": first_path.name,
        "bronze_replay": replay_path.name,
        "bronze_objects": sum(COUNTS.values()),
        "bronze_bytes": TOTAL_BYTES,
        "silver_receipt": silver.receipt_path.name,
        "silver_receipt_sha256": fingerprint(silver.receipt_path),
        "gold_receipt": gold_receipt.name,
        "gold_receipt_sha256": publication.receipt_sha256,
        "tables": {
            item.artifact.spec.name: {
                "rows": len(item.rows),
                "parquet_sha256": item.artifact.sha256,
                "content_sha256": item.content_sha256,
            }
            for item in tables
        },
    }
    receipt_path = _record(inputs.manifests, "prepared", receipt)
    return {**receipt, "prepared_path": str(receipt_path)}


def _receipt_path(inputs: Inputs, name: object, prefix: str, sha: object) -> Path:
    if not isinstance(name, str) or not re.fullmatch(prefix + r"[0-9a-f]{32}\.json", name):
        raise DeploymentError("Unexpected receipt filename.")
    path = inputs.manifests / name
    if not isinstance(sha, str) or fingerprint(path) != sha:
        raise DeploymentError("Prepared receipt checksum mismatch.")
    return path


def selected_publication(
    inputs: Inputs, prepared_receipt: Path, vintage: str
) -> tuple[PublicationPlan, dict[str, Any]]:
    """Rebuild the publication plan from exact preparation evidence, never latest files."""
    if prepared_receipt.parent.resolve() != inputs.manifests.resolve():
        raise DeploymentError("Select preparation evidence in the explicit workspace manifests.")
    if not re.fullmatch(r"gdp_deploy_prepared_[0-9a-f]{32}\.json", prepared_receipt.name):
        raise DeploymentError("Select a complete preparation receipt.")
    _, receipt = _read_document(prepared_receipt)
    handoffs = {item.pin.dataset_id: item.manifest_sha256 for item in inputs.preflight()}
    if (
        receipt.get("schema_version") != 1
        or receipt.get("status") != "prepared"
        or receipt.get("vintage_sha256") != vintage
        or receipt.get("source_inventory_sha256") != fingerprint(inputs.sources)
        or receipt.get("handoffs") != handoffs
        or receipt.get("bronze_objects") != 53
        or receipt.get("bronze_bytes") != TOTAL_BYTES
    ):
        raise DeploymentError("Preparation differs from the explicit input selection.")
    silver = _receipt_path(
        inputs,
        receipt["silver_receipt"],
        "gdp_resilience_silver_",
        receipt["silver_receipt_sha256"],
    )
    gold = _receipt_path(
        inputs, receipt["gold_receipt"], "gdp_resilience_gold_", receipt["gold_receipt_sha256"]
    )
    plan = prepare_publication(
        inputs.sources,
        inputs.handoff_dir,
        silver,
        inputs.root / "silver",
        gold,
        inputs.root / "gold",
        vintage,
    )
    return plan, receipt


@dataclass(frozen=True, slots=True)
class DatabaseTarget:
    """Operator-reviewed direct endpoint and exact database, not an inferred branch."""

    target_id: str
    host: str
    database: str
    port: int = 5432
    production: bool = False

    def validate(self) -> None:
        if self.production:
            if self.target_id != "neon-prod-gdp":
                raise DeploymentError("Select the explicit production GDP target.")
        elif not re.fullmatch(r"(?:local|neon-dev)-[a-z0-9][a-z0-9-]{0,62}", self.target_id):
            raise DeploymentError("Select a local-* or neon-dev-* target.")
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,63}", self.database) or not 1 <= self.port <= 65535:
            raise DeploymentError("Select the exact database and port.")
        if self.target_id.startswith("local-"):
            if self.host not in ("127.0.0.1", "localhost"):
                raise DeploymentError("Local publication must use loopback PostgreSQL.")
        elif (
            not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)*\.neon\.tech", self.host)
            or "-pooler" in self.host
            or self.port != 5432
        ):
            raise DeploymentError("Select the reviewed direct Neon hostname.")

    def dsn(self, environ: Mapping[str, str], role: str) -> str:
        """Check dedicated explicit connection settings before opening any connection."""
        from psycopg.conninfo import conninfo_to_dict

        self.validate()
        if role not in ("ADMIN", "WRITER", "READER"):
            raise DeploymentError("Unknown connection role.")
        prefix = "DPL_PRODUCTION" if self.production else "DPL_GDP_POSTGRES"
        value = environ.get(f"{prefix}_{role}_DSN")
        if not value:
            raise DeploymentError("Set the dedicated GDP connection variable.")
        try:
            settings = conninfo_to_dict(value)
        except Exception:
            raise DeploymentError("Invalid dedicated database connection settings.") from None
        if (
            settings.get("host") != self.host
            or settings.get("dbname") != self.database
            or settings.get("port") != str(self.port)
            or not settings.get("user")
            or any(settings.get(key) for key in ("service", "hostaddr", "options"))
            or any(environ.get(key) for key in ("PGHOSTADDR", "PGSERVICE", "PGOPTIONS"))
            or (self.target_id.startswith("neon-") and settings.get("sslmode") != "verify-full")
        ):
            raise DeploymentError("Connection settings do not match the reviewed direct target.")
        return value


def initialize_target(target: DatabaseTarget, environ: Mapping[str, str]) -> dict[str, object]:
    """Separate explicit DDL step; existing roles must already be configured."""
    import psycopg

    dsn = target.dsn(environ, "ADMIN")
    with psycopg.connect(dsn, autocommit=False, connect_timeout=10) as connection:
        if (connection.info.host, connection.info.dbname, connection.info.port) != (
            target.host,
            target.database,
            target.port,
        ):
            raise DeploymentError("Connected endpoint differs from the reviewed target.")
        return initialize_schema(connection)


def deploy_database(
    inputs: Inputs,
    prepared_receipt: Path,
    vintage: str,
    target: DatabaseTarget,
    environ: Mapping[str, str],
    *,
    verify_only: bool,
) -> dict[str, Any]:
    """Publish explicitly, then independently read back through the dedicated reader.

    Publication and verification are separate receipts: verification failure does
    not imply that a previously committed transaction was rolled back.
    """
    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    plan, evidence = selected_publication(inputs, prepared_receipt, vintage)
    tables = load_gold(plan)
    expected = {
        item.artifact.spec.name: {
            "rows": len(item.rows),
            "parquet_sha256": item.artifact.sha256,
            "content_sha256": item.content_sha256,
        }
        for item in tables
    }
    if expected != evidence["tables"]:
        raise DeploymentError("Prepared table identities differ from Gold evidence.")
    reader_dsn = target.dsn(environ, "READER")
    reader = GDPReader(
        plan, tables, dsn=reader_dsn, target_id=target.target_id, production=target.production
    )
    if not verify_only:
        writer_dsn = target.dsn(environ, "WRITER")
        if conninfo_to_dict(writer_dsn)["user"] == conninfo_to_dict(reader_dsn)["user"]:
            raise DeploymentError("Use different writer and reader logins.")
        # Validate reader readiness before the first database write.
        with psycopg.connect(reader_dsn, autocommit=False, connect_timeout=10) as connection:
            _begin(connection, readonly=True)
            require_reader(connection)
            verify_schema(connection)
            connection.rollback()
        with psycopg.connect(writer_dsn, autocommit=False, connect_timeout=10) as connection:
            if (connection.info.host, connection.info.dbname, connection.info.port) != (
                target.host,
                target.database,
                target.port,
            ):
                raise DeploymentError("Connected endpoint differs from the reviewed target.")
            _begin(connection, readonly=True)
            identity = connection.execute(
                "SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication "
                "OR rolbypassrls), pg_has_role(current_user,%s,'USAGE'), "
                "has_schema_privilege(%s,'CREATE') "
                "FROM pg_catalog.pg_roles WHERE rolname=current_user",
                (WRITER, SCHEMA),
            ).fetchone()
            if identity != (True, True, False):
                raise DeploymentError("Use a dedicated non-elevated GDP writer.")
            verify_schema(connection)
            for name in ("schema_contract", "vintages", *TABLES):
                relation = f"{SCHEMA}.{name}"
                permissions = connection.execute(
                    "SELECT has_table_privilege(%s,'SELECT'), has_table_privilege(%s,'INSERT'), "
                    "has_table_privilege(%s,'UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'), "
                    "has_any_column_privilege(%s,'UPDATE,REFERENCES')",
                    (relation, relation, relation, relation),
                ).fetchone()
                if permissions != (True, name != "schema_contract", False, False):
                    raise DeploymentError("Writer effective privileges are invalid.")
            connection.rollback()
            result = publish(
                connection,
                plan,
                tables,
                target_id=target.target_id,
                verify_only=False,
                production=target.production,
            )
        path = _record(
            inputs.manifests,
            "publication",
            {
                **result,
                "gold_receipt_sha256": plan.receipt_sha256,
                "created_at": datetime.now(UTC).isoformat(),
            },
        )
        publication_path: str | None = str(path)
    else:
        publication_path = None
    (accepted,) = reader.discover()
    verified = {
        "operation": "verify",
        "status": "verified",
        "target_id": target.target_id,
        "vintage_sha256": plan.vintage,
        "tables": expected,
        "acceptance": accepted,
        "publication_receipt": publication_path,
        "created_at": datetime.now(UTC).isoformat(),
    }
    verification_path = _record(inputs.manifests, "verification", verified)
    return {**verified, "verification_receipt": str(verification_path)}
