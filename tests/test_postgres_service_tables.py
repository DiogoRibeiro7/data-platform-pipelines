"""The dataset service checks injected table definitions; its defaults match the publisher's."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from data_platform_pipelines.ons_pay.publish_plan import _NULLABLE_FIELDS, _TABLES
from data_platform_pipelines.ons_pay.publish_sinks import _SQL_TYPES, postgres_service_tables
from data_platform_pipelines.serving import postgres_service as service
from data_platform_pipelines.serving.postgres_service import ColumnDefinition


def test_service_defaults_equal_the_ons_publisher_definitions() -> None:
    """The defaults stand in for the publisher's contract the service used to import."""
    assert dict(service.MANAGED_TABLES) == postgres_service_tables()


def test_publisher_definitions_reproduce_the_original_column_contract() -> None:
    """Expected catalogue columns are computed exactly as before the injection."""
    tables = postgres_service_tables()
    assert list(tables) == [f"public.ons_pay_{table}" for table in _TABLES]
    for table, contract in _TABLES.items():
        original = [
            (
                name,
                _SQL_TYPES[name].lower().replace("char(", "character("),
                name not in _NULLABLE_FIELDS,
            )
            for name in ("record_id", "model_version", *contract.columns)
        ]
        assert service._expected_columns(tables[f"public.ons_pay_{table}"]) == original


def test_migration_declares_each_managed_table_column() -> None:
    """The defaults describe the tables the packaged migration creates, in order."""
    (migration,) = service.migrations()
    for relation, columns in service.MANAGED_TABLES.items():
        body = migration.sql.split(f"CREATE TABLE IF NOT EXISTS {relation} (\n", 1)[1]
        declared = body.split("\n")[: len(columns)]
        assert declared == [
            f"  {column.name} {column.sql_type}{'' if column.nullable else ' NOT NULL'},"
            for column in columns
        ]


def test_schema_check_compares_only_the_injected_tables() -> None:
    tables = {
        "public.example": (
            ColumnDefinition("id", "CHAR(8)", False),
            ColumnDefinition("note", "TEXT", True),
        )
    }
    compared: list[tuple[str, Any]] = []

    def columns(connection: object, relation: str) -> list[Any]:
        observed = service._expected_columns(tables[relation]) if relation in tables else []
        compared.append((relation, observed))
        return observed

    with (
        patch.object(service, "_columns", side_effect=columns),
        patch.object(service, "_primary_key", return_value=True),
    ):
        # The stub reports no columns for the service's own ledger tables.
        assert service._schemas_match(MagicMock(), tables) is False
    # Only the injected data table is inspected, never the ONS defaults.
    assert compared[0] == (
        "public.example",
        [("id", "character(8)", True), ("note", "text", False)],
    )
    assert [relation for relation, _ in compared] == ["public.example", "dpl_curated.publications"]


@pytest.mark.parametrize("operation", ["verify_service", "apply_migrations"])
def test_entry_points_pass_injected_or_default_tables_to_the_checks(operation: str) -> None:
    def connection() -> MagicMock:
        handle = MagicMock(autocommit=False)
        handle.info.transaction_status = 0
        handle.execute.return_value.fetchone.return_value = (True,)
        handle.execute.return_value.fetchall.return_value = service._expected_history()
        return handle

    injected = {"public.example": (ColumnDefinition("id", "TEXT", False),)}
    with patch.object(service, "_checks", return_value={"ready": True}) as checks:
        getattr(service, operation)(connection())
        getattr(service, operation)(connection(), tables=injected)
    assert [call.args[1] for call in checks.call_args_list] == [service.MANAGED_TABLES, injected]
