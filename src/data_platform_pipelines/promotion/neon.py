"""Explicit production promotion of existing verified analytical artifacts."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

from data_platform_pipelines.gdp_resilience.deploy import (
    DatabaseTarget,
    DeploymentError,
    Inputs,
    deploy_database,
    selected_publication,
)
from data_platform_pipelines.gdp_resilience.postgres import (
    SCHEMA,
    TABLES,
    _begin,
    initialize_schema,
    load_gold,
    schema_sha256,
    verify_schema,
)
from data_platform_pipelines.gdp_resilience.reader import require_reader
from data_platform_pipelines.ons_pay import postgres_cli as ons_workflow
from data_platform_pipelines.ons_pay.publish_cli import run_publication
from data_platform_pipelines.ons_pay.publish_evidence import validate_attempt_id
from data_platform_pipelines.serving.postgres_service import (
    ColumnDefinition,
    apply_migrations,
    preview_service,
    verify_service,
)

if TYPE_CHECKING:
    from psycopg import Connection

    from data_platform_pipelines.ons_pay.catalog import VintageKey
    from data_platform_pipelines.ons_pay.publish_plan import PublishPlan

GDP_TARGET = "neon-prod-gdp"
ONS_TARGET = "neon-prod-ons"
_WRITE_OPERATIONS = {"init-schema", "publish-gdp", "publish-ons"}


@contextmanager
def _connect(target: DatabaseTarget, dsn: str) -> Iterator[Connection[Any]]:
    """Check the actual connected target before executing any database statements."""
    import psycopg

    with psycopg.connect(dsn, autocommit=False, connect_timeout=10) as connection:
        if (connection.info.host, connection.info.dbname, connection.info.port) != (
            target.host,
            target.database,
            target.port,
        ):
            raise DeploymentError("Connected endpoint differs from the reviewed production target.")
        yield connection


def _ons_tables() -> dict[str, tuple[ColumnDefinition, ...]]:
    """The ONS publisher's definitions of the tables the dataset service checks."""
    # Imported on use: the publisher needs the optional analytics extra.
    from data_platform_pipelines.ons_pay.publish_sinks import postgres_service_tables

    return postgres_service_tables()


def _initialize(target: DatabaseTarget, settings: Mapping[str, str]) -> dict[str, object]:
    """Reuse the two independent, additive schema contracts; no branch reset or data import."""
    with _connect(target, target.dsn(settings, "ADMIN")) as connection:
        ons = apply_migrations(connection, tables=_ons_tables())
        gdp = initialize_schema(connection)
    return {"status": "initialized", "ons": ons, "gdp": gdp}


def _status(target: DatabaseTarget, settings: Mapping[str, str]) -> dict[str, object]:
    """Inspect schema and relation counts; do not confuse counts with accepted data."""
    with _connect(target, target.dsn(settings, "READER")) as connection:
        ons = verify_service(connection, tables=_ons_tables())
        _begin(connection, readonly=True)
        try:
            if ons["status"] == "ready":
                from data_platform_pipelines.ons_pay.postgres_catalog import _reader

                _reader(connection)
            gdp_relations: tuple[str, ...] = (f"{SCHEMA}.schema_contract", f"{SCHEMA}.vintages")
            gdp_relations += tuple(f"{SCHEMA}.{name}" for name in TABLES)
            present = connection.execute(
                "SELECT count(*) FROM unnest(%s::text[]) name "
                "WHERE pg_catalog.to_regclass(name) IS NOT NULL",
                (list(gdp_relations),),
            ).fetchone()
            gdp_ready = present == (len(gdp_relations),)
            if gdp_ready:
                require_reader(connection)
                verify_schema(connection)
            relations: list[str] = []
            if ons["status"] == "ready":
                relations.extend(f"public.ons_pay_{name}" for name in ons_workflow.TABLES)
            if gdp_ready:
                relations.extend(f"{SCHEMA}.{name}" for name in TABLES)
            counts: dict[str, int] = {}
            for relation in relations:
                # The relation names come exclusively from installed model constants.
                row = connection.execute(f"SELECT count(*) FROM {relation}").fetchone()
                if row is None or type(row[0]) is not int:
                    raise DeploymentError("Could not count the installed analytical relation.")
                counts[relation] = row[0]
            ready = ons["status"] == "ready" and gdp_ready
            return {
                "status": "schema_ready" if ready else "not_ready",
                "writes": False,
                "ons": ons,
                "gdp_schema_ready": gdp_ready,
                "relation_row_counts": counts,
                "accepted_vintages_verified": False,
            }
        finally:
            connection.rollback()


def _ons_plans(root: Path, key: VintageKey) -> tuple[PublishPlan, ...]:
    """Load and validate both existing curated plans before opening any database."""
    from data_platform_pipelines.ons_pay.publish_plan import plan_ons_pay_publishing

    return tuple(
        plan_ons_pay_publishing(data_root=root, vintage=key, table=table, shape="relational")
        for table in ons_workflow.TABLES
    )


def _ons_preview(plans: tuple[PublishPlan, ...]) -> dict[str, object]:
    from data_platform_pipelines.ons_pay.publish_reconcile import expected_sink_fingerprint

    return {
        "status": "previewed",
        "writes": False,
        "tables": {
            plan.table: {
                "rows": plan.source_rows,
                "source_plan_sha256": plan.records_sha256,
                "expected_sink_sha256": expected_sink_fingerprint(plan, sink="postgresql"),
            }
            for plan in plans
        },
    }


def _verify_ons_reader(target: DatabaseTarget, dsn: str) -> None:
    from data_platform_pipelines.ons_pay.postgres_catalog import _reader

    with _connect(target, dsn) as connection:
        if verify_service(connection, tables=_ons_tables())["status"] != "ready":
            raise DeploymentError("Production ONS schema is not ready.")
        _begin(connection, readonly=True)
        try:
            _reader(connection)
        finally:
            connection.rollback()


def _require_ons_writer(connection: Connection[Any]) -> None:
    """Reject elevated writers, missing grants and permissions to delete existing data."""
    identity = connection.execute(
        "SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls), "
        "pg_has_role(current_user, 'dpl_curated_writer', 'USAGE'), "
        "has_database_privilege(current_database(), 'CREATE'), "
        "has_schema_privilege('dpl_curated', 'CREATE') "
        "FROM pg_catalog.pg_roles WHERE rolname=current_user"
    ).fetchone()
    if identity != (True, True, False, False):
        raise DeploymentError("Use a dedicated non-elevated production ONS writer.")
    for relation in (
        "public.ons_pay_geography_year",
        "public.ons_pay_local_authority_yoy",
        "dpl_curated.publications",
        "dpl_curated.schema_migrations",
    ):
        permissions = connection.execute(
            "SELECT has_table_privilege(%s,'SELECT'), has_table_privilege(%s,'INSERT'), "
            "has_table_privilege(%s,'UPDATE'), "
            "has_table_privilege(%s,'DELETE,TRUNCATE,REFERENCES,TRIGGER'), "
            "has_any_column_privilege(%s,'REFERENCES')",
            (relation, relation, relation, relation, relation),
        ).fetchone()
        expected = (
            True,
            relation != "dpl_curated.schema_migrations",
            relation.startswith("public."),
            False,
            False,
        )
        if permissions != expected:
            raise DeploymentError("Production ONS writer privileges differ from the contract.")
        column_updates = connection.execute(
            "SELECT has_any_column_privilege(%s,'UPDATE')", (relation,)
        ).fetchone()
        if not relation.startswith("public.") and column_updates != (False,):
            raise DeploymentError("Production writer must not change acceptance metadata.")
    if connection.execute(
        "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')"
    ).fetchone() != (False,):
        raise DeploymentError("Production writer must not insert migration history.")


def _publish_ons(
    args: argparse.Namespace,
    target: DatabaseTarget,
    settings: Mapping[str, str],
    key: VintageKey,
    plans: tuple[PublishPlan, ...],
) -> dict[str, object]:
    """Publish from existing local Parquet, index accepted evidence, then verify as reader."""
    from psycopg.conninfo import conninfo_to_dict

    from data_platform_pipelines.ons_pay.postgres_catalog import PostgresCatalog
    from data_platform_pipelines.ons_pay.publish_reconcile import reconcile_postgres

    if os.name != "posix":
        raise DeploymentError("ONS publication requires a native POSIX evidence filesystem.")
    validate_attempt_id(args.attempt_id)
    reader_dsn = target.dsn(settings, "READER")
    writer_dsn = target.dsn(settings, "WRITER")
    if conninfo_to_dict(reader_dsn)["user"] == conninfo_to_dict(writer_dsn)["user"]:
        raise DeploymentError("Use separate production reader and writer logins.")
    _verify_ons_reader(target, reader_dsn)
    args.target_id = ONS_TARGET
    attempts = {table: str(uuid5(UUID(args.attempt_id), table)) for table in ons_workflow.TABLES}
    with _connect(target, writer_dsn) as connection:
        if verify_service(connection, tables=_ons_tables())["status"] != "ready":
            raise DeploymentError("Production ONS schema is not ready.")
        _begin(connection, readonly=True)
        try:
            _require_ons_writer(connection)
            # Do not use the existing upsert to silently repair a drifted production vintage.
            for plan in plans:
                report = reconcile_postgres(plan, connection)
                if report.observed_count and not report.passed:
                    raise DeploymentError("Existing ONS vintage differs; refusing implicit repair.")
        finally:
            connection.rollback()
        # The existing sink executes unqualified CREATE TABLE IF NOT EXISTS.
        for setting, value in (
            ("search_path", "public, pg_catalog"),
            ("statement_timeout", "60000ms"),
            ("lock_timeout", "5000ms"),
        ):
            query = "SELECT pg_catalog.set_config(%s,%s,false)"
            connection.execute(query, (setting, value)).close()
        connection.commit()
        for table in ons_workflow.TABLES:
            code, _ = run_publication(
                [
                    *ons_workflow._publish_args(args, table),
                    "--apply",
                    "--record-evidence",
                    "--attempt-id",
                    attempts[table],
                ],
                postgres_connection=connection,
            )
            if code:
                raise DeploymentError("ONS publication incomplete; inspect accepted evidence.")
        ons_workflow._index_verified(args, {"attempts": attempts}, connection)
    catalog = PostgresCatalog(args.data_root, dsn=reader_dsn, target_id=ONS_TARGET)
    verification = catalog.verify_vintage(key)
    return {**verification, "attempts": attempts}


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Select a reviewed production target and run one explicit deployment stage."""
    parser = argparse.ArgumentParser(prog="data-platform-lab neon-production", allow_abbrev=False)
    parser.add_argument(
        "operation",
        choices=(
            "plan",
            "status",
            "init-schema",
            "preview-gdp",
            "publish-gdp",
            "verify-gdp",
            "preview-ons",
            "publish-ons",
            "verify-ons",
        ),
    )
    parser.add_argument("--db-host", required=True)
    parser.add_argument("--db-name", required=True)
    parser.add_argument("--confirm-host", help="Repeat the reviewed host for production writes.")
    parser.add_argument("--sources", type=Path)
    parser.add_argument("--handoff-dir", type=Path)
    parser.add_argument("--work-root", type=Path)
    parser.add_argument("--prepared-receipt", type=Path)
    parser.add_argument("--vintage-sha256")
    parser.add_argument("--data-root", type=Path)
    parser.add_argument("--registry-commit")
    parser.add_argument("--source-sha256")
    parser.add_argument("--attempt-id")
    args = parser.parse_args(argv)
    operation = args.operation
    if operation in _WRITE_OPERATIONS and args.confirm_host != args.db_host:
        parser.error("Production writes require --confirm-host matching the reviewed --db-host.")
    if operation not in _WRITE_OPERATIONS and args.confirm_host is not None:
        parser.error("--confirm-host applies only to explicit production write operations.")
    settings = os.environ if environ is None else environ
    target = DatabaseTarget(GDP_TARGET, args.db_host, args.db_name, production=True)
    try:
        target.validate()
        if operation == "plan":
            result: dict[str, Any] = {
                "status": "previewed",
                "writes": False,
                "database_connected": False,
                "ons": preview_service(),
                "gdp_schema_sha256": schema_sha256(),
                "gdp_tables": {name: spec.count for name, spec in TABLES.items()},
            }
        elif operation == "status":
            result = _status(target, settings)
        elif operation == "init-schema":
            result = _initialize(target, settings)
        elif operation.endswith("-gdp"):
            if not all(
                (
                    args.sources,
                    args.handoff_dir,
                    args.work_root,
                    args.prepared_receipt,
                    args.vintage_sha256,
                )
            ):
                parser.error("Select the exact verified GDP preparation and local artifacts.")
            inputs = Inputs(args.sources, args.handoff_dir, args.work_root.resolve())
            if operation == "preview-gdp":
                prepared = args.prepared_receipt
                vintage = args.vintage_sha256
                plan, evidence = selected_publication(inputs, prepared, vintage)
                actual = {
                    item.artifact.spec.name: {
                        "rows": len(item.rows),
                        "parquet_sha256": item.artifact.sha256,
                        "content_sha256": item.content_sha256,
                    }
                    for item in load_gold(plan)
                }
                if actual != evidence["tables"]:
                    raise DeploymentError("GDP files differ from preparation evidence.")
                result = {
                    "status": "previewed",
                    "writes": False,
                    "vintage_sha256": plan.vintage,
                    "tables": actual,
                }
            else:
                result = deploy_database(
                    inputs,
                    args.prepared_receipt,
                    args.vintage_sha256,
                    target,
                    settings,
                    verify_only=operation == "verify-gdp",
                )
        else:
            from data_platform_pipelines.ons_pay.catalog import VintageKey

            root = args.data_root
            commit = args.registry_commit
            digest = args.source_sha256
            if not isinstance(root, Path) or not isinstance(commit, str):
                parser.error("Select the existing ONS curated root and full source pins.")
            if not isinstance(digest, str):
                parser.error("Select the full ONS source SHA-256.")
            key = VintageKey(1, commit, digest)
            plans = _ons_plans(root, key)
            if operation == "preview-ons":
                result = _ons_preview(plans)
            elif operation == "publish-ons":
                if args.attempt_id is None:
                    parser.error("Select a canonical UUID for the publication attempt.")
                result = _publish_ons(args, target, settings, key, plans)
            else:
                from data_platform_pipelines.ons_pay.postgres_catalog import PostgresCatalog

                reader_dsn = target.dsn(settings, "READER")
                catalog = PostgresCatalog(root, dsn=reader_dsn, target_id=ONS_TARGET)
                result = catalog.verify_vintage(key)
    except Exception:
        parser.exit(
            1,
            "Production stage incomplete. Inspect private settings and evidence; "
            "verify the exact vintage before retrying possible committed writes.\n",
        )
    print(json.dumps(result, indent=2, allow_nan=False))
    if result["status"] == "not_ready":
        parser.exit(2, "Production schema is not ready.\n")


if __name__ == "__main__":
    main()
