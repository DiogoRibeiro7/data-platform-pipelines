"""Read accepted GDP Gold data using one verified, read-only PostgreSQL snapshot.

The configured Gold artifacts are independently validated once at startup.
The publication ledger cannot substitute for the selected local evidence.
Every data request reconciles the complete selected table before pagination.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from data_platform_pipelines.gdp_resilience.postgres import (
    READER,
    SCHEMA,
    TABLES,
    WRITER,
    PublicationPlan,
    Row,
    Scalar,
    VerifiedTable,
    _begin,
    _hash,
    _identity,
    checked_rows,
    content_sha256,
    verify_schema,
)

if TYPE_CHECKING:
    from psycopg import Connection


class ReaderError(ValueError):
    """The accepted data or dedicated reader is unavailable or invalid."""


class SelectionError(ValueError):
    """A query is not part of the fixed, bounded research contract."""


class VintageNotFound(ReaderError):
    """No accepted vintage matches the explicit selection."""


@dataclass(frozen=True, slots=True)
class PageQuery:
    """Fixed filters and bounded pagination, shared by API and Python callers."""

    table: str
    vintage_sha256: str
    country_iso3: str | None = None
    geo: str | None = None
    level: str | None = None
    sector: str | None = None
    start_year: int | None = None
    end_year: int | None = None
    limit: int = 100
    offset: int = 0

    def validate(self) -> None:
        """Reject unknown tables, incompatible filters and unsafe ranges."""
        if self.table not in TABLES:
            raise SelectionError("Unknown research table.")
        if not isinstance(self.vintage_sha256, str) or not re.fullmatch(
            r"[0-9a-f]{64}", self.vintage_sha256
        ):
            raise SelectionError("Select the full vintage SHA-256.")
        patterns = {
            "country_iso3": r"[A-Z]{3}",
            "geo": r"[A-Z0-9_]{2,16}",
            "level": r"a10|a64",
            "sector": r"[A-Z][A-Z0-9_-]{0,15}",
        }
        for field, pattern in patterns.items():
            value = getattr(self, field)
            if value is not None and (
                field not in TABLES[self.table].column_names
                or not isinstance(value, str)
                or re.fullmatch(pattern, value) is None
            ):
                raise SelectionError(f"Invalid filter for this table: {field}")
        for year in (self.start_year, self.end_year):
            if year is not None and (type(year) is not int or not 1995 <= year <= 2025):
                raise SelectionError("Years must be integers between 1995 and 2025.")
        if (
            self.start_year is not None
            and self.end_year is not None
            and self.start_year > self.end_year
        ):
            raise SelectionError("Start year must not exceed end year.")
        if (
            type(self.limit) is not int
            or not 1 <= self.limit <= 100
            or type(self.offset) is not int
            or not 0 <= self.offset <= 100_000
        ):
            raise SelectionError("Invalid page bounds.")

    def page(self, rows: tuple[Row, ...]) -> dict[str, object]:
        """Filter verified, naturally ordered rows without coercion or imputation."""
        self.validate()
        spec = TABLES[self.table]
        positions = {name: index for index, name in enumerate(spec.column_names)}
        filters = {
            name: value
            for name in ("country_iso3", "geo", "level", "sector")
            if (value := getattr(self, name)) is not None
        }
        selected: list[dict[str, Scalar]] = []
        for row in rows:
            year = row[positions["year"]]
            if type(year) is not int:
                raise ReaderError("Invalid year in reconciled table.")
            if (
                (self.start_year is not None and year < self.start_year)
                or (self.end_year is not None and year > self.end_year)
                or any(row[positions[name]] != value for name, value in filters.items())
            ):
                continue
            selected.append(dict(zip(spec.column_names, row, strict=True)))
        return {
            "table": self.table,
            "total": len(selected),
            "limit": self.limit,
            "offset": self.offset,
            "rows": selected[self.offset : self.offset + self.limit],
        }


def require_reader(connection: Connection[Any]) -> None:
    """Check effective login privileges, not merely the nominal group grants."""
    identity = connection.execute(
        "SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls), "
        "pg_has_role(current_user, %s, 'USAGE'), "
        "pg_has_role(current_user, %s, 'MEMBER'), "
        "has_database_privilege(current_database(), 'CREATE'), "
        "has_schema_privilege('public', 'CREATE'), "
        "has_schema_privilege(%s, 'CREATE') "
        "FROM pg_catalog.pg_roles WHERE rolname=current_user",
        (READER, WRITER, SCHEMA),
    ).fetchone()
    if identity != (True, True, False, False, False, False):
        raise ReaderError("A dedicated least-privilege reader identity is required.")
    for name in ("schema_contract", "vintages", *TABLES):
        relation = f"{SCHEMA}.{name}"
        privileges = connection.execute(
            "SELECT has_table_privilege(%s, 'SELECT'), "
            "has_table_privilege(%s, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'), "
            "has_any_column_privilege(%s, 'INSERT,UPDATE,REFERENCES')",
            (relation, relation, relation),
        ).fetchone()
        if privileges != (True, False, False):
            raise ReaderError("Reader effective table privileges are invalid.")


class GDPReader:
    """An explicitly selected, locally verified Gold vintage.

    Each request owns a dedicated connection and a repeatable-read, read-only
    transaction. Only rows read from that transaction, after exact reconciliation
    against the startup baseline, are eligible to be returned.
    """

    def __init__(
        self,
        plan: PublicationPlan,
        tables: tuple[VerifiedTable, ...],
        *,
        dsn: str,
        target_id: str,
        production: bool = False,
    ) -> None:
        if production:
            valid_target = target_id == "neon-prod-gdp"
        else:
            match = re.fullmatch(r"(?:local|neon-dev)-[a-z0-9][a-z0-9-]{0,62}", target_id)
            valid_target = match is not None
        if not dsn.strip() or not valid_target:
            raise SelectionError("Select a dedicated reader and exact target.")
        if tuple(item.artifact for item in tables) != plan.artifacts or {
            item.artifact.spec.name for item in tables
        } != set(TABLES):
            raise ReaderError("Incomplete trusted Gold baseline.")
        self.vintage = plan.vintage
        self._dsn = dsn
        self._tables = {item.artifact.spec.name: item for item in tables}
        self._expected = _identity(plan, tables, target_id)

    @contextmanager
    def _session(self) -> Iterator[Connection[Any]]:
        import psycopg

        try:
            with psycopg.connect(self._dsn, autocommit=False, connect_timeout=10) as connection:
                try:
                    _begin(connection, readonly=True)
                    require_reader(connection)
                    verify_schema(connection)
                    yield connection
                finally:
                    connection.rollback()
        except ReaderError:
            raise
        except Exception:
            # Do not expose driver messages, connection settings or source data.
            raise ReaderError("Accepted GDP data is unavailable or invalid.") from None

    def _acceptance(self, connection: Connection[Any]) -> dict[str, object]:
        row = connection.execute(
            f"SELECT identity, gold_receipt_sha256, accepted_at FROM {SCHEMA}.vintages "
            "WHERE vintage_sha256=%s",
            (self.vintage,),
        ).fetchone()
        if row is None:
            raise VintageNotFound("Selected vintage is not accepted.")
        if row[0] != self._expected:
            raise ReaderError("Publication ledger differs from trusted Gold evidence.")
        accepted_at = row[2]
        if not isinstance(accepted_at, datetime) or accepted_at.utcoffset() is None:
            raise ReaderError("Invalid acceptance timestamp.")
        return {
            **self._expected,
            "gold_receipt_sha256": _hash(row[1]),
            "accepted_at": accepted_at.isoformat(),
        }

    def _reconciled(self, connection: Connection[Any], name: str) -> tuple[Row, ...]:
        item = self._tables[name]
        spec = item.artifact.spec
        actual = connection.execute(
            f"SELECT {', '.join(spec.column_names)} FROM {SCHEMA}.{spec.name} "
            "WHERE vintage_sha256=%s LIMIT %s",
            (self.vintage, spec.count + 1),
        ).fetchall()
        rows = checked_rows(spec, actual, self.vintage)
        if rows != item.rows or content_sha256(rows) != item.content_sha256:
            raise ReaderError("Accepted table no longer reconciles with trusted evidence.")
        return rows

    def discover(self) -> tuple[dict[str, object], ...]:
        """List only the configured accepted vintage after checking all four tables."""
        with self._session() as connection:
            acceptance = self._acceptance(connection)
            for name in self._tables:
                self._reconciled(connection, name)
            return (acceptance,)

    def read(self, query: PageQuery) -> dict[str, object]:
        """Return one verified page; drift outside its filters is also rejected."""
        query.validate()
        if query.vintage_sha256 != self.vintage:
            raise VintageNotFound("Requested vintage is not configured.")
        with self._session() as connection:
            acceptance = self._acceptance(connection)
            rows = self._reconciled(connection, query.table)
            return {"vintage": acceptance, **query.page(rows)}
