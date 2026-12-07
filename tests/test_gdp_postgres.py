"""Verify the frozen typed PostgreSQL schema and exact-vintage row fingerprints."""

from __future__ import annotations

from dataclasses import replace

import pytest

from data_platform_pipelines.gdp_resilience.postgres import (
    TABLES,
    PublicationError,
    TableSpec,
    checked_rows,
    content_sha256,
    schema_sha256,
    schema_statements,
)

VINTAGE = "a" * 64
SMALL = TableSpec(
    "fixture",
    (("code", "VARCHAR"), ("year", "INTEGER"), ("value", "DOUBLE"), ("vintage_sha256", "VARCHAR")),
    ("code", "year"),
    2,
)


def test_typed_row_fingerprint_is_order_independent_after_key_sort() -> None:
    first = ("A", 2024, 0.0, VINTAGE)
    second = ("B", 2024, None, VINTAGE)
    rows = checked_rows(SMALL, [second, first], VINTAGE)
    assert rows == (first, second)
    assert content_sha256(rows) == content_sha256(
        checked_rows(SMALL, [("A", 2024, -0.0, VINTAGE), second], VINTAGE)
    )
    assert content_sha256(rows) != content_sha256(
        checked_rows(SMALL, [("A", 2024, 1.0, VINTAGE), second], VINTAGE)
    )


@pytest.mark.parametrize(
    "bad",
    [
        ("A", 2024, float("nan"), VINTAGE),
        ("A", 2024, float("inf"), VINTAGE),
        ("A", True, 1.0, VINTAGE),
        ("A", 2024, 1, VINTAGE),
        ("A", 2024, 1.0, "b" * 64),
        (None, 2024, 1.0, VINTAGE),
        ("A\x00", 2024, 1.0, VINTAGE),
    ],
)
def test_invalid_row_is_rejected(bad: tuple[object, ...]) -> None:
    with pytest.raises(PublicationError):
        checked_rows(replace(SMALL, count=1), [bad], VINTAGE)


def test_schema_has_immutable_composite_keys_and_append_only_writer() -> None:
    assert len(TABLES) == 4
    assert sum(spec.count for spec in TABLES.values()) == 34_865
    ddl = "\n".join(schema_statements())
    assert len(schema_sha256()) == 64
    for spec in TABLES.values():
        assert f"PRIMARY KEY ({', '.join(spec.primary_key)})" in ddl
    assert "GRANT INSERT" in ddl
    assert "GRANT UPDATE" not in ddl and "GRANT DELETE" not in ddl
    assert "DROP TABLE" not in ddl


def test_duplicate_key_cannot_be_accepted() -> None:
    row = ("A", 2024, 1.0, VINTAGE)
    with pytest.raises(PublicationError, match="duplicate"):
        checked_rows(SMALL, [row, row], VINTAGE)
