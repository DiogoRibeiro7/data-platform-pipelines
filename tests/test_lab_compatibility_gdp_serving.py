"""Byte-equality with data-platform-lab for the P6-3 modules: GDP serving and deploy.

PostgreSQL publication (``gdp_resilience/postgres.py``) binds a Gold receipt to the source pins
and the Silver receipt, verifies every Gold table, and publishes all four under a ledger
identity. The reader (``gdp_resilience/reader.py``) and its loopback API (``reader_api.py``)
serve one accepted vintage, and only after reconciling it with that evidence. The deployment
(``gdp_resilience/deploy.py``) prepares Bronze, Silver and Gold from verified storage, then
publishes and verifies them in separate stages. Their receipts, ledger identities, SQL,
responses and refusals must not change when the lab starts importing these modules from here.

Every expected value below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a
``git archive`` export, with DataExcept 1.2.0, DuckDB 2.0.1, pyarrow 26.0.1 and this
repository's locked FastAPI, on Python 3.13), and frozen here. The scenario code is shared: it
is the code that ran against the lab.

The inputs are P6-2's synthetic snapshots and helpers (``tests/test_lab_compatibility_gdp.py``).
Companion files bring the snapshots to the 53 objects and 8,518,600 bytes that the deployment
requires, and they are already in a local store, so HTTPS is never opened. Clocks and run
identifiers are fixed. Each stage's receipts get neutral paths and LF line ends before the next
stage reads them.

PostgreSQL is a stand-in, not a database. It records every statement and its parameters, and it
answers from the schemas, tables, keys, rows and grants that those statements created. The live
test (``tests/test_gdp_postgres_live.py``) runs the same modules against PostgreSQL.
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import importlib
import json
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast, get_args

import pytest
import test_lab_compatibility_gdp as gdp_scenarios
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.cli import main as umbrella
from data_platform_pipelines.gdp_resilience import (
    bronze,
    deploy,
    deploy_cli,
    gold,
    gold_cli,
    postgres,
    postgres_cli,
    reader,
    reader_api,
    reader_cli,
    silver,
)
from data_platform_pipelines.registry import fetch as registry_fetch
from data_platform_pipelines.registry import handoff as registry_handoff

SOURCE_COMMIT = "3c77d3129c0fd0676b63c0ffa518bc9b7d261211"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# serving/gdp_postgres.py, serving/gdp_postgres_cli.py, serving/gdp_reader.py,
# serving/gdp_reader_api.py, serving/gdp_reader_cli.py, orchestration/gdp_deploy.py and
# orchestration/gdp_deploy_cli.py at SOURCE_COMMIT. ``scenarios`` takes ``modules`` and an empty
# scratch directory. ``modules`` holds the modules it drives, in the roles the lab's play:
# ``postgres``, ``postgres_cli``, ``reader``, ``reader_api``, ``reader_cli``, ``deploy``,
# ``deploy_cli`` and ``umbrella`` (the command dispatcher), and P6-2's roles ``bronze``,
# ``silver``, ``gold``, ``gold_cli``, ``handoff``, ``fetch`` and ``LocalBlobStore``. It also holds
# ``gdp``, the scenario code of tests/test_lab_compatibility_gdp.py, whose synthetic snapshots
# and helpers these scenarios build on.

COMPANIONS = {"wdi": 7, "a10": 4, "a64": 3}
"""Companion files added to P6-2's WDI, A10 and A64 snapshots: 25, 16, 7 and 5 objects."""
TOTAL_BYTES = 8_518_600
"""The deployment's byte total; the last A64 companion is padded up to it."""
SCHEMA = "dpl_gdp_v1"
GROUP_WRITER = "dpl_curated_writer"
GROUP_READER = "dpl_curated_reader"
TARGET = "local-example-gdp"
OTHER_TARGET = "local-example-other"
PRODUCTION_TARGET = "neon-prod-gdp"
HOST = "127.0.0.1"
PRODUCTION_HOST = "example.neon.tech"
DATABASE = "example_gdp"
ADMIN = "example_admin"
WRITER = "example_writer"
READER = "example_reader"
LOGINS: dict[str, tuple[bool, tuple[str, ...]]] = {
    ADMIN: (True, ()),
    WRITER: (False, (GROUP_WRITER,)),
    READER: (False, (GROUP_READER,)),
}
"""The stand-in's logins: whether each is a superuser, and the group roles it belongs to."""
ACCEPTED = datetime(2026, 12, 7, 12, 0, 2, tzinfo=UTC)
"""What ``CURRENT_TIMESTAMP`` gives a row in the stand-in."""
BUCKET = "example-bucket"
ENDPOINT = "https://" + "0" * 32 + ".r2.cloudflarestorage.com"
VARIABLES = ("DPL_GDP_", "DPL_PRODUCTION_", "PGHOSTADDR", "PGSERVICE", "PGOPTIONS", "AWS_")
"""Prefixes of the variables the commands read; unset while the scenarios run."""
TYPES = {"timestamptz": "timestamp with time zone"}
"""Type names that PostgreSQL's ``format_type`` spells differently from the DDL."""


def _dsn(user: str, host: str = HOST, **settings: str) -> str:
    values = {"host": host, "port": "5432", "dbname": DATABASE, "user": user, **settings}
    return " ".join(f"{key}={value}" for key, value in values.items())


DSNS = {
    "DPL_GDP_POSTGRES_ADMIN_DSN": _dsn(ADMIN),
    "DPL_GDP_POSTGRES_WRITER_DSN": _dsn(WRITER),
    "DPL_GDP_POSTGRES_READER_DSN": _dsn(READER),
}
"""The dedicated development connection variables, one login each."""


def _digest(value: Any) -> str:
    """The SHA-256 of ``value`` as JSON."""
    return hashlib.sha256(json.dumps(value).encode("utf-8")).hexdigest()


def _result(modules: Any, function: Callable[[], Any], scratch: Path | None = None) -> Any:
    """What ``function()`` returned, as JSON holds it, or the class and message it raised.

    With ``scratch``, paths under it are neutral (P6-2's ``_neutral``), in either outcome.
    """
    try:
        text = json.dumps(function(), default=str)
    except Exception as error:
        message = f"{type(error).__name__}: {error}"
        return message if scratch is None else modules.gdp._neutral(message, scratch)
    return json.loads(text if scratch is None else modules.gdp._neutral(text, scratch))


@contextlib.contextmanager
def _environment(values: dict[str, str] | None = None) -> Iterator[None]:
    """Unset the variables the commands read, then set ``values``; restore them after."""
    saved = {name: value for name, value in os.environ.items() if name.startswith(VARIABLES)}
    for name in saved:
        del os.environ[name]
    os.environ.update(values or {})
    try:
        yield
    finally:
        for name in [name for name in os.environ if name.startswith(VARIABLES)]:
            del os.environ[name]
        os.environ.update(saved)


@contextlib.contextmanager
def _uninstalled(modules: Any, *names: str) -> Iterator[None]:
    """Import ``names`` as if no extra installed them; the reader API is imported again.

    The lab's reader API module imports FastAPI when it is imported, so it is taken out of
    ``sys.modules`` for the duration, as in a process that has not imported it yet.
    """
    api = modules.reader_api
    package, _, attribute = api.__name__.rpartition(".")
    saved = {name: sys.modules.get(name) for name in (*names, api.__name__)}
    loaded = cast(dict[str, Any], sys.modules)
    loaded.update(dict.fromkeys(names))
    del loaded[api.__name__]
    try:
        yield
    finally:
        for name, module in saved.items():
            if module is None:
                loaded.pop(name, None)
            else:
                loaded[name] = module
        setattr(loaded[package], attribute, api)


# The PostgreSQL stand-in.


class _DatabaseError(Exception):
    """Raised where PostgreSQL would refuse a statement or a connection."""


def _split(text: str) -> list[str]:
    """``text`` split at the commas outside parentheses and quotes, each part stripped."""
    parts: list[str] = []
    depth, quoted, current = 0, False, ""
    for char in text:
        if char == "'":
            quoted = not quoted
        elif not quoted and char in "()":
            depth += 1 if char == "(" else -1
        if char == "," and depth == 0 and not quoted:
            parts.append(current.strip())
            current = ""
        else:
            current += char
    parts.append(current.strip())
    return parts


def _logged(value: Any) -> Any:
    """A statement parameter as the log holds it."""
    if type(value).__name__ == "Jsonb":
        return {"Jsonb": value.obj}
    return list(value) if isinstance(value, tuple) else value


def _stored(value: Any) -> Any:
    """A parameter as a column holds it: a JSON parameter becomes what ``jsonb`` returns."""
    if type(value).__name__ == "Jsonb":
        return json.loads(json.dumps(value.obj))
    return value


def _copied(state: dict[str, Any]) -> dict[str, Any]:
    """A transaction's working copy. Rows and definitions are replaced, never changed in place."""
    return {
        "schemas": list(state["schemas"]),
        "tables": {
            name: {
                **table,
                "grants": {role: set(granted) for role, granted in table["grants"].items()},
                "rows": list(table["rows"]),
            }
            for name, table in state["tables"].items()
        },
    }


def _tampered(
    state: dict[str, Any], relation: str, change: Callable[[dict[str, Any]], dict[str, Any]]
) -> dict[str, Any]:
    """A copy of ``state`` in which ``change`` replaced some of a table's definition or rows."""
    copied = _copied(state)
    table = copied["tables"][relation]
    copied["tables"][relation] = {**table, **change(table)}
    return copied


def _table(definition: str) -> dict[str, Any]:
    """A table from the element list of a ``CREATE TABLE`` statement."""
    table: dict[str, Any] = {
        "columns": [],
        "key": [],
        "foreign": [],
        "defaults": {},
        "grants": {},
        "triggers": 0,
        "rows": [],
    }
    for item in _split(definition):
        if match := re.fullmatch(r"PRIMARY KEY \((.*)\)", item):
            table["key"] = match[1].split(", ")
        elif match := re.fullmatch(r"FOREIGN KEY \((\w+)\) REFERENCES (\w+\.\w+)\((\w+)\)", item):
            table["foreign"].append([match[1], match[2], match[3]])
        elif match := re.fullmatch(
            r"(\w+) (text|integer|bigint|double precision|boolean|jsonb|timestamptz)"
            r"( PRIMARY KEY)?( NOT NULL)?(?: DEFAULT (\w+))?",
            item,
        ):
            required = bool(match[3] or match[4])
            table["columns"].append([match[1], TYPES.get(match[2], match[2]), required])
            if match[3]:
                table["key"] = [match[1]]
            if match[5]:
                table["defaults"][match[1]] = match[5]
        else:
            raise _DatabaseError(f"unexpected table element: {item}")
    for column in table["columns"]:
        column[2] = column[2] or column[0] in table["key"]
    return table


def _relation(tables: dict[str, Any], name: str) -> dict[str, Any]:
    if name not in tables:
        raise _DatabaseError(f'relation "{name}" does not exist')
    return cast(dict[str, Any], tables[name])


def _held(table: dict[str, Any], roles: tuple[str, ...]) -> set[str]:
    return set().union(*(table["grants"].get(role, set()) for role in roles))


def _allowed(table: dict[str, Any], user: str, privilege: str) -> None:
    superuser, groups = LOGINS[user]
    if not superuser and privilege not in _held(table, (user, *groups)):
        raise _DatabaseError(f"permission denied: {privilege}")


def _insert(tables: dict[str, Any], table: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    """Add ``rows``, with column defaults, NOT NULL, primary and foreign keys enforced."""
    names = [column[0] for column in table["columns"]]
    defaults = {name: ACCEPTED for name, value in table["defaults"].items()}
    keys = {tuple(row[name] for name in table["key"]) for row in table["rows"]}
    references = {
        column: {row[target] for row in _relation(tables, relation)["rows"]}
        for column, relation, target in table["foreign"]
    }
    for given in rows:
        if set(given) - set(names):
            raise _DatabaseError("column does not exist")
        row = {name: given.get(name, defaults.get(name)) for name in names}
        if any(row[name] is None for name, _, required in table["columns"] if required):
            raise _DatabaseError("null value violates a not-null constraint")
        key = tuple(row[name] for name in table["key"])
        if key in keys:
            raise _DatabaseError("duplicate key value violates a unique constraint")
        if any(row[column] not in values for column, values in references.items()):
            raise _DatabaseError("insert violates a foreign key constraint")
        keys.add(key)
        table["rows"].append(row)


def _evaluate(
    expression: str, parameters: Iterator[Any], tables: dict[str, Any], user: str
) -> bool:
    """One expression of a role or privilege query, for the connected login."""
    superuser, groups = LOGINS[user]
    if expression == (
        "NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)"
    ):
        return not superuser
    match = re.fullmatch(r"(\w+)\((.*)\)", expression)
    if match is None:
        raise _DatabaseError(f"unexpected expression: {expression}")
    arguments: list[Any] = []
    for argument in _split(match[2]):
        if argument == "%s":
            arguments.append(next(parameters))
        elif argument == "current_user":
            arguments.append(user)
        elif argument == "current_database()":
            arguments.append(DATABASE)
        elif re.fullmatch(r"'[^']*'", argument):
            arguments.append(argument[1:-1])
        else:
            raise _DatabaseError(f"unexpected argument: {argument}")
    function = match[1]
    if function == "pg_has_role" and arguments[0] == user:
        return superuser or arguments[1] in groups
    if function in ("has_database_privilege", "has_schema_privilege"):
        # Only superusers create here: the schema's owner is one, and public's CREATE is revoked.
        return superuser
    if function in ("has_table_privilege", "has_any_column_privilege"):
        roles: tuple[str, ...] = (user, *groups)
        everything = superuser
        if len(arguments) == 3:
            roles, everything = (arguments[0],), False
        relation, privileges = arguments[-2:]
        held = _held(_relation(tables, relation), roles)
        return everything or bool(held & set(privileges.split(",")))
    raise _DatabaseError(f"unexpected function: {function}")


def _statement(
    connection: _Connection, state: dict[str, Any], sql: str, values: list[Any]
) -> list[tuple[Any, ...]]:
    """What PostgreSQL would answer to one of the statements the GDP modules issue."""
    user, tables = connection.user, state["tables"]
    superuser = LOGINS[user][0]
    if sql.startswith(("SET TRANSACTION ", "SET LOCAL ")):
        return []
    if sql == "SELECT pg_try_advisory_xact_lock(%s)":
        return [(not connection.database.busy,)]
    if sql == "SELECT to_regnamespace(%s)":
        return [(values[0] if values[0] in state["schemas"] else None,)]
    if match := re.fullmatch(r"(CREATE SCHEMA (\w+)|CREATE TABLE ((\w+)\.\w+) \((.*)\))", sql):
        if not superuser or (match[4] is not None and match[4] not in state["schemas"]):
            raise _DatabaseError("permission denied: CREATE")
        if match[2] is not None:
            state["schemas"].append(match[2])
        else:
            tables[match[3]] = _table(match[5])
        return []
    if match := re.fullmatch(
        r"REVOKE ALL ON SCHEMA \w+ FROM PUBLIC|GRANT USAGE ON SCHEMA \w+ TO .+"
        r"|GRANT (\w+) ON (ALL TABLES IN SCHEMA (\w+)|.+) TO (.+)",
        sql,
    ):
        if not superuser:
            raise _DatabaseError("permission denied: GRANT")
        if match[1] is not None:
            schema = match[3]
            names = [name for name in tables if name.startswith(f"{schema}.")]
            for name in names if schema is not None else match[2].split(", "):
                for role in match[4].split(", "):
                    _relation(tables, name)["grants"].setdefault(role, set()).add(match[1])
        return []
    if match := re.fullmatch(r"INSERT INTO (\w+\.\w+)(?:\((.*)\))? VALUES \((.*)\)", sql):
        table = _relation(tables, match[1])
        _allowed(table, user, "INSERT")
        names = match[2].split(", ") if match[2] else [column[0] for column in table["columns"]]
        _insert(tables, table, [dict(zip(names, map(_stored, values), strict=True))])
        return []
    if sql.startswith(("SELECT a.attname, pg_catalog.format_type(", "SELECT a.attname FROM ")):
        found = tables.get(values[0])
        if found is None:
            return []
        if sql.startswith("SELECT a.attname FROM "):
            return [(name,) for name in found["key"]]
        return [tuple(column) for column in found["columns"]]
    if sql.startswith("SELECT count(*) FROM pg_trigger "):
        found = tables.get(values[0])
        return [(0 if found is None else found["triggers"],)]
    if sql.startswith("SELECT count(*) FROM pg_constraint "):
        found = tables.get(values[0])
        foreign = [] if found is None else found["foreign"]
        return [(sum(relation == values[1] for _, relation, _ in foreign),)]
    roles = re.fullmatch(r"SELECT (.*) FROM pg_catalog\.pg_roles WHERE rolname=current_user", sql)
    if roles or (sql.startswith("SELECT ") and " FROM " not in sql):
        parameters = iter(values)
        selected = roles[1] if roles else sql.removeprefix("SELECT ")
        return [tuple(_evaluate(item, parameters, tables, user) for item in _split(selected))]
    if match := re.fullmatch(
        r"SELECT (.+?) FROM (\w+\.\w+)( WHERE vintage_sha256=%s)?"
        r"(?: ORDER BY (\w+))?(?: LIMIT (%s|\d+))?",
        sql,
    ):
        table = _relation(tables, match[2])
        _allowed(table, user, "SELECT")
        names = match[1].split(", ")
        if set(names) - {column[0] for column in table["columns"]}:
            raise _DatabaseError("column does not exist")
        parameters = iter(values)
        rows = list(table["rows"])
        if match[3]:
            vintage = next(parameters)
            rows = [row for row in rows if row["vintage_sha256"] == vintage]
        if match[4]:
            rows.sort(key=lambda row: row[match[4]])
        if match[5]:
            rows = rows[: int(next(parameters) if match[5] == "%s" else match[5])]
        return [tuple(row[name] for name in names) for row in rows]
    raise _DatabaseError(f"unexpected statement: {sql}")


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self.rows)


class _Connection:
    """A psycopg connection to the stand-in, with one transaction at a time."""

    def __init__(self, database: _Database, user: str) -> None:
        self.database, self.user, self.autocommit = database, user, False
        self.work: dict[str, Any] | None = None
        host, name, port = database.endpoint
        self.info = SimpleNamespace(host=host, dbname=name, port=port, transaction_status=0)

    def __enter__(self) -> _Connection:
        return self

    def __exit__(self, kind: object, *exception: object) -> None:
        if kind is None:
            self.commit()
        else:
            self.rollback()
        self.database.log.append([self.user, "close()"])

    def working(self) -> dict[str, Any]:
        """The open transaction's state; a statement opens one, as psycopg does."""
        if self.work is None:
            self.work = _copied(self.database.state)
            self.info.transaction_status = 2
        return self.work

    def execute(self, query: str, params: Any = None) -> _Result:
        sql = " ".join(query.split())
        values = list(params or ())
        self.database.log.append([self.user, sql, [_logged(value) for value in values]])
        self.database.statements.add(sql)
        return _Result(_statement(self, self.working(), sql, values))

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def commit(self) -> None:
        self.database.log.append([self.user, "commit()"])
        if self.work is not None:
            self.database.state = self.work
        self.work, self.info.transaction_status = None, 0

    def rollback(self) -> None:
        self.database.log.append([self.user, "rollback()"])
        self.work, self.info.transaction_status = None, 0


class _Cursor:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exception: object) -> None:
        return None

    def copy(self, statement: str) -> _Copy:
        return _Copy(self.connection, " ".join(statement.split()))


class _Copy:
    """``COPY ... FROM STDIN``: the rows written are inserted when the copy ends."""

    def __init__(self, connection: _Connection, sql: str) -> None:
        self.connection, self.sql = connection, sql
        self.rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _Copy:
        return self

    def write_row(self, row: Any) -> None:
        self.rows.append(tuple(row))

    def __exit__(self, kind: object, *exception: object) -> None:
        if kind is not None:
            return
        connection = self.connection
        entry = {"rows": len(self.rows), "sha256": _digest(self.rows)}
        connection.database.log.append([connection.user, self.sql, entry])
        connection.database.statements.add(self.sql)
        match = re.fullmatch(r"COPY (\w+\.\w+) \((.*)\) FROM STDIN", self.sql)
        if match is None:
            raise _DatabaseError(f"unexpected copy: {self.sql}")
        tables = connection.working()["tables"]
        table = _relation(tables, match[1])
        _allowed(table, connection.user, "INSERT")
        names = match[2].split(", ")
        _insert(tables, table, [dict(zip(names, row, strict=True)) for row in self.rows])


class _Database:
    """A PostgreSQL stand-in: the schemas, tables, rows and grants its statements create."""

    def __init__(self, statements: set[str], state: dict[str, Any] | None = None) -> None:
        self.state = _copied(state or {"schemas": [], "tables": {}})
        self.log: list[Any] = []
        self.statements = statements
        """Every statement any stand-in was given."""
        self.busy = False
        """Whether another session holds the publication lock."""
        self.refused = False
        """Whether connections fail."""
        self.endpoint: tuple[str, str, int] = (HOST, DATABASE, 5432)
        """The host, database and port connections report."""

    def connect(self, conninfo: str, **options: Any) -> _Connection:
        settings = importlib.import_module("psycopg.conninfo").conninfo_to_dict(conninfo)
        user = settings.get("user")
        self.log.append(["connect", user, sorted(options.items())])
        if self.refused or user not in LOGINS:
            raise _DatabaseError("connection refused")
        return _Connection(self, user)

    def entries(self, start: int = 0) -> str:
        """How many log entries there are from ``start``, and their digest."""
        return f"{len(self.log) - start} {_digest(self.log[start:])}"


@contextlib.contextmanager
def _connected(modules: Any, database: _Database) -> Iterator[None]:
    """``psycopg.connect`` opens connections to ``database``."""
    with modules.gdp._patched(importlib.import_module("psycopg"), connect=database.connect):
        yield


def _session(
    modules: Any, database: _Database, user: str, operation: Callable[[Any], Any]
) -> dict[str, Any]:
    """``operation(connection)`` on a new connection as ``user``: its result and statements."""
    start = len(database.log)
    connection = _Connection(database, user)
    return {
        "result": _result(modules, partial(operation, connection)),
        "log": database.entries(start),
    }


def _ledger(state: dict[str, Any]) -> list[Any]:
    """The accepted vintages: each identity's digest (``publication`` holds one in full)."""
    return [
        {**row, "identity": _digest(row["identity"]), "accepted_at": row["accepted_at"].isoformat()}
        for row in state["tables"][f"{SCHEMA}.vintages"]["rows"]
    ]


def _catalogue(state: dict[str, Any]) -> dict[str, Any]:
    """What the statements created: each table's columns, keys, grants and stored rows."""
    return {
        "schemas": state["schemas"],
        "tables": {
            name: {
                "columns": [
                    f"{column} {kind}{' NOT NULL' if required else ''}"
                    for column, kind, required in table["columns"]
                ],
                "key": table["key"],
                "foreign": table["foreign"],
                "defaults": table["defaults"],
                "grants": {
                    role: sorted(granted) for role, granted in sorted(table["grants"].items())
                },
                "rows": len(table["rows"]),
                "sha256": _digest([list(row.values()) for row in table["rows"]])
                if name != f"{SCHEMA}.vintages"
                else None,
            }
            for name, table in state["tables"].items()
        },
    }


def _drifts(state: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The published database, each time with one thing changed behind the modules' backs."""
    economy, vintages = f"{SCHEMA}.country_economy_year", f"{SCHEMA}.vintages"
    naive = ACCEPTED.replace(tzinfo=None)
    return {
        "contract": _tampered(
            state,
            f"{SCHEMA}.schema_contract",
            lambda t: {"rows": [{"version": 1, "sha256": "0" * 64}]},
        ),
        "column_type": _tampered(
            state,
            economy,
            lambda t: {
                "columns": [
                    [name, "numeric" if name == "population" else kind, required]
                    for name, kind, required in t["columns"]
                ]
            },
        ),
        "primary_key": _tampered(state, economy, lambda t: {"key": t["key"][:-1]}),
        "trigger": _tampered(state, economy, lambda t: {"triggers": 1}),
        "foreign_key": _tampered(state, economy, lambda t: {"foreign": []}),
        "writer_update": _tampered(
            state,
            economy,
            lambda t: {
                "grants": {**t["grants"], GROUP_WRITER: {*t["grants"][GROUP_WRITER], "UPDATE"}}
            },
        ),
        "reader_select": _tampered(
            state, economy, lambda t: {"grants": {**t["grants"], GROUP_READER: set()}}
        ),
        "reader_login_insert": _tampered(
            state, vintages, lambda t: {"grants": {**t["grants"], READER: {"INSERT"}}}
        ),
        "writer_login_update": _tampered(
            state, vintages, lambda t: {"grants": {**t["grants"], WRITER: {"UPDATE"}}}
        ),
        "row_changed": _tampered(
            state,
            economy,
            lambda t: {"rows": [{**t["rows"][0], "nominal_gdp_usd": -1.0}, *t["rows"][1:]]},
        ),
        "row_added": _tampered(
            state, economy, lambda t: {"rows": [*t["rows"], {**t["rows"][0], "year": 1994}]}
        ),
        "row_removed": _tampered(state, economy, lambda t: {"rows": t["rows"][1:]}),
        "ledger": _tampered(
            state,
            vintages,
            lambda t: {
                "rows": [
                    {**row, "identity": {**row["identity"], "target_id": OTHER_TARGET}}
                    for row in t["rows"]
                ]
            },
        ),
        "accepted_at": _tampered(
            state,
            vintages,
            lambda t: {"rows": [{**row, "accepted_at": naive} for row in t["rows"]]},
        ),
    }


# The deployment's inputs and stages.


def _deployment(modules: Any, scratch: Path) -> SimpleNamespace:
    """P6-2's synthetic snapshots brought to the deployment's scope, already in a local store."""
    gdp = modules.gdp
    snapshots = gdp._snapshots
    counts = {gdp.WDI: COMPANIONS["wdi"], gdp.A10: COMPANIONS["a10"], gdp.A64: COMPANIONS["a64"]}

    def scoped() -> dict[str, dict[str, bytes]]:
        files: dict[str, dict[str, bytes]] = snapshots()
        for dataset, count in counts.items():
            for number in range(1, count + 1):
                text = f"# Companion {number}\n\nA companion file: verified, never modelled.\n"
                files[dataset][f"raw/companion-{number}.md"] = text.encode("utf-8")
        size = sum(len(payload) for objects in files.values() for payload in objects.values())
        files[gdp.A64][f"raw/companion-{counts[gdp.A64]}.md"] += b"." * (TOTAL_BYTES - size)
        return files

    (scratch / "p").mkdir()
    with gdp._patched(gdp, _snapshots=scoped):
        layout: SimpleNamespace = gdp._layout(scratch / "p")
    layout.work = scratch / "w"
    layout.objects = layout.work / "object-store"
    store = modules.LocalBlobStore(layout.objects)
    for dataset, files in layout.snapshots.items():
        for name, payload in sorted(files.items()):
            store.put_bytes(f"canonical/{dataset}/{gdp._digest(payload)}/{name}", payload)
    (scratch / "o").mkdir()
    layout.original = gdp._layout(scratch / "o")  # P6-2's 39 objects: out of the scope
    layout.source = [
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--work-root",
        str(layout.work),
    ]
    layout.statements = set()
    return layout


@contextlib.contextmanager
def _stages(modules: Any, scratch: Path, prefix: str) -> Iterator[None]:
    """Fixed clocks and run identifiers, no HTTPS, and neutral receipts between the stages."""
    gdp, deploy = modules.gdp, modules.deploy

    def neutral(function: Callable[..., Any], paths: Callable[..., list[Any]]) -> Any:
        def run(*args: Any) -> Any:
            result = function(*args)
            for path in paths(result, *args):
                gdp._rewrite(Path(path), scratch)
            return result

        return run

    def bronze_receipts(result: Any, prepared: Any, store: Any, directory: Path) -> list[Any]:
        return sorted(directory.glob("registry_handoff_ingestion_*.json"))

    stages = {
        "execute_batch": neutral(deploy.execute_batch, bronze_receipts),
        "curate_silver": neutral(deploy.curate_silver, lambda result, *_: [result.receipt_path]),
        "materialize_gold": neutral(
            deploy.materialize_gold, lambda result, *_: [result["receipt_path"]]
        ),
        "_record": neutral(deploy._record, lambda result, *_: [result]),
    }
    with (
        gdp._patched(modules.handoff, datetime=gdp._Clock(), uuid4=gdp._Ids("b")),
        gdp._patched(modules.silver, datetime=gdp._Clock(), uuid4=gdp._Ids("c")),
        gdp._patched(modules.gold, datetime=gdp._Clock(), uuid4=gdp._Ids("d")),
        gdp._patched(deploy, datetime=gdp._Clock(), uuid4=gdp._Ids(prefix), **stages),
        gdp._patched(modules.fetch, build_opener=gdp._no_network),
    ):
        yield


@contextlib.contextmanager
def _gold_rows(modules: Any) -> Iterator[None]:
    """Give Gold and the publication contract the small Eurostat cubes' row counts (P6-2)."""
    tables = modules.postgres.TABLES
    saved = dict(tables)
    for name, rows in modules.gdp.GOLD_ROWS.items():
        tables[name] = dataclasses.replace(tables[name], count=rows)
    try:
        with modules.gdp._eurostat_rows(modules):
            yield
    finally:
        tables.update(saved)


def _listing(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


# The scenarios.


def constant_scenarios(modules: Any) -> dict[str, Any]:
    """The contract constants: schema, roles, lock, table definitions, scope and R2 rules."""
    postgres, deploy = modules.postgres, modules.deploy
    constants = {
        "postgres": [
            postgres.SCHEMA,
            postgres.WRITER,
            postgres.READER,
            postgres.LOCK_ID,
            postgres.SHA256.pattern,
            postgres.PG_TYPES,
        ],
        "tables": [
            [
                spec.name,
                [f"{name}:{kind}" for name, kind in spec.columns],
                spec.keys,
                spec.count,
                spec.primary_key,
            ]
            for spec in postgres.TABLES.values()
        ],
        "deploy": [deploy.COUNTS, deploy.TOTAL_BYTES, deploy.R2_PREFIX, deploy.R2_ENDPOINT.pattern],
        "reader_api": list(get_args(modules.reader_api.TableName)),
    }
    return dict(modules.gdp._plain(constants))


def contract_scenarios(modules: Any) -> dict[str, Any]:
    """The schema statements and digest, the digests identities hash, and the row checks."""
    postgres = modules.postgres
    vintage = "a" * 64
    columns = (
        ("geo", "VARCHAR"),
        ("year", "INTEGER"),
        ("value", "DOUBLE"),
        ("flag", "BOOLEAN"),
        ("cells", "BIGINT"),
        ("vintage_sha256", "VARCHAR"),
    )
    spec = postgres.TableSpec("example_year", columns, ("geo", "year"), 2)
    rows = [("PT", 2021, 0.0, None, 3, vintage), ("EU27_2020", 2021, -0.0, True, None, vintage)]
    other = ("PT", 2022, 1.5, False, 4, vintage)

    def check(*changed: tuple[Any, ...]) -> Any:
        return _result(modules, partial(postgres.checked_rows, spec, list(changed), vintage))

    checked = postgres.checked_rows(spec, rows, vintage)
    hashes = ("a" * 64, "A" * 64, "a" * 63, " " + "a" * 64, 64, None)
    return {
        "statements": list(postgres.schema_statements()),
        "schema_sha256": postgres.schema_sha256(),
        "hash": [_result(modules, partial(postgres._hash, value)) for value in hashes],
        "digest": [postgres._digest(b""), postgres._digest(b"example\r\n")],
        "json": postgres._json({"b": [1.5, None, True, -0.0], "a": "é"}).decode(),
        "spec": [list(spec.column_names), list(spec.primary_key)],
        "checked": modules.gdp._plain(checked),
        "content_sha256": [
            postgres.content_sha256(checked),
            postgres.content_sha256(((0.0, "a"),)),
            postgres.content_sha256(((-0.0, "a"),)),
            postgres.content_sha256(()),
        ],
        "refusals": [
            check(rows[0]),
            check(*rows, other),
            check(rows[0], rows[0]),
            check(rows[0], other[:-1]),
            check(rows[0], (*other[:-1], "b" * 64)),
            check(rows[0], ("PT", 2022, 1, False, 4, vintage)),
            check(rows[0], ("PT", True, 1.5, False, 4, vintage)),
            check(rows[0], ("PT", 2022, 1.5, 1, 4, vintage)),
            check(rows[0], ("PT", 2022, 1.5, False, 4.0, vintage)),
            check(rows[0], ("PT", 2022, float("nan"), False, 4, vintage)),
            check(rows[0], ("PT", 2022, float("-inf"), False, 4, vintage)),
            check(rows[0], ("P\x00T", 2022, 1.5, False, 4, vintage)),
            check(rows[0], (None, 2022, 1.5, False, 4, vintage)),
            check(rows[0], ("PT", None, 1.5, False, 4, vintage)),
        ],
    }


def deploy_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """Plan, prepare and preview the deployment from the local store, without HTTPS."""
    gdp, cli = modules.gdp, modules.deploy_cli
    results: dict[str, Any] = {}
    source, stored = layout.source, _listing(layout.objects)
    r2 = ["--backend", "r2", "--r2-bucket", BUCKET, "--r2-endpoint", ENDPOINT]
    with gdp._command_line():
        plan = partial(cli.main, ["plan", *source, "--backend", "local"], environ={})
        results["plan"] = gdp._run(plan, scratch)
        results["plan_r2"] = gdp._run(
            partial(cli.main, ["plan", *source, *r2], environ={}), scratch
        )
        results["plan_wrote"] = sorted(path.name for path in layout.work.iterdir())
        with _stages(modules, scratch, "e"):
            prepare = partial(cli.main, ["prepare", *source, "--backend", "local"], environ={})
            results["prepare"] = gdp._run(prepare, scratch)
    prepared = results["prepare"]["stdout"]
    manifests = layout.work / "manifests"
    layout.prepared = manifests / Path(prepared["prepared_path"]).name
    layout.vintage = prepared["vintage_sha256"]
    layout.silver_receipt = manifests / prepared["silver_receipt"]
    layout.gold_receipt = manifests / prepared["gold_receipt"]
    receipts = sorted(manifests.glob("*.json"))
    results["receipts"] = {path.name: gdp._digest(path.read_bytes()) for path in receipts}
    results["deploy_receipts"] = {
        path.name: json.loads(path.read_bytes())
        for path in receipts
        if path.name.startswith("gdp_deploy_")
    }
    results["store_unchanged"] = _listing(layout.objects) == stored
    results["outputs"] = [
        [f"{name}/{path}", digest]
        for name in ("silver", "gold")
        for path, digest in _listing(layout.work / name).items()
    ]
    selection = ["--prepared-receipt", str(layout.prepared), "--vintage-sha256", layout.vintage]
    with gdp._command_line():
        preview = partial(cli.main, ["preview", *source, *selection], environ={})
        results["preview"] = gdp._run(preview, scratch)
    return results


def publication_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """The publication plan and the verified Gold tables, and what selection and loading refuse."""
    gdp, postgres = modules.gdp, modules.postgres
    silver_root, gold_root = layout.work / "silver", layout.work / "gold"
    select = partial(
        postgres.prepare_publication,
        layout.sources,
        layout.handoffs,
        layout.silver_receipt,
        silver_root,
    )
    plan = select(layout.gold_receipt, gold_root, layout.vintage)
    tables = postgres.load_gold(plan)
    layout.plan, layout.tables = plan, tables
    results: dict[str, Any] = {
        "plan": {
            "vintage": plan.vintage,
            "receipt_sha256": plan.receipt_sha256,
            "inputs": gdp._plain(plan.inputs),
            "sql_sha256": plan.sql_sha256,
            "attribution": gdp._plain(plan.attribution),
            "artifacts": [
                [item.spec.name, gdp._neutral(str(item.path), scratch), item.sha256]
                for item in plan.artifacts
            ],
        },
        "tables": {
            item.artifact.spec.name: {
                "rows": len(item.rows),
                "content_sha256": item.content_sha256,
                "sha256": _digest(item.rows),
                "first": gdp._plain(item.rows[0]),
                "last": gdp._plain(item.rows[-1]),
            }
            for item in tables
        },
        "identity": gdp._plain(postgres._identity(plan, tables, TARGET)),
    }
    receipt = json.loads(layout.gold_receipt.read_bytes())
    path = scratch / "refusal-gold-receipt.json"

    def prepare(document: Any) -> Any:
        path.write_bytes(gdp._json(document))
        return _result(modules, lambda: select(path, gold_root, layout.vintage).vintage, scratch)

    first = receipt["outputs"][0]
    results["select"] = [
        _result(modules, partial(select, layout.gold_receipt, gold_root, "A" * 64), scratch),
        _result(modules, partial(select, layout.gold_receipt, gold_root, "a" * 64), scratch),
        _result(modules, partial(select, layout.gold_receipt, gold_root, None), scratch),
        _result(
            modules, partial(select, scratch / "missing.json", gold_root, layout.vintage), scratch
        ),
        prepare(receipt),
        prepare(gdp._changed(receipt, ("pipeline_name",), "gdp_resilience_silver")),
        prepare(gdp._changed(receipt, ("status",), "failed")),
        prepare(gdp._changed(receipt, ("schema_version",), 2)),
        prepare(gdp._changed(receipt, ("model_version",), 2)),
        prepare(gdp._changed(receipt, ("silver_model_version",), 2)),
        prepare(gdp._changed(receipt, ("vintage_sha256",), "b" * 64)),
        prepare(gdp._changed(receipt, ("silver_receipt_sha256",), "c" * 64)),
        prepare(gdp._changed(receipt, ("silver_run_id",), "c" * 32)),
        prepare(gdp._changed(receipt, ("sql_sha256", "country_economy_year"), "0" * 64)),
        prepare(gdp._changed(receipt, ("inputs", 0, "rows"), 1)),
        prepare(gdp._changed(receipt, ("source_attribution",))),
        prepare(gdp._changed(receipt, ("outputs",), {})),
        prepare(gdp._changed(receipt, ("outputs",), [1, 2, 3, 4])),
        prepare(gdp._changed(receipt, ("outputs",), receipt["outputs"][1:])),
        prepare(gdp._changed(receipt, ("outputs",), [*receipt["outputs"], first])),
        prepare(gdp._changed(receipt, ("outputs", 0, "rows"), first["rows"] + 1)),
        prepare(gdp._changed(receipt, ("outputs", 0, "status"), "failed")),
        prepare(gdp._changed(receipt, ("outputs", 0, "status"), "reused")),
        prepare(gdp._changed(receipt, ("outputs", 0, "sha256"), "B" * 64)),
        prepare(gdp._changed(receipt, ("outputs", 0, "sha256"))),
    ]
    tampered = scratch / "gt"
    shutil.copytree(gold_root, tampered)
    economy = next(item for item in plan.artifacts if item.spec.name == "country_economy_year")
    wealth = next(item for item in plan.artifacts if item.spec.name == "country_wealth_year")
    (tampered / economy.path.relative_to(gold_root)).write_bytes(b"tampered")
    swapped = tuple(
        dataclasses.replace(item, path=wealth.path, sha256=wealth.sha256)
        if item is economy
        else item
        for item in plan.artifacts
    )
    tampered_plan = select(layout.gold_receipt, tampered, layout.vintage)
    results["load"] = [
        _result(modules, partial(postgres.load_gold, tampered_plan)),
        _result(modules, partial(postgres.load_gold, dataclasses.replace(plan, artifacts=swapped))),
        _result(modules, partial(postgres.load_gold, dataclasses.replace(plan, vintage="b" * 64))),
    ]
    return results


def database_scenarios(modules: Any, layout: SimpleNamespace) -> dict[str, Any]:
    """Schema initialization, publication, replay and verification on the stand-in; refusals."""
    postgres = modules.postgres
    plan, tables = layout.plan, layout.tables
    results: dict[str, Any] = {}
    database = _Database(layout.statements)
    initialize = postgres.initialize_schema
    results["initialize"] = [
        _session(modules, database, WRITER, initialize),
        _session(modules, database, ADMIN, initialize),
        _session(modules, database, ADMIN, initialize),
        _session(modules, database, WRITER, initialize),
    ]
    layout.initialized = _copied(database.state)
    results["initialized"] = _catalogue(database.state)

    def publish(**options: Any) -> Callable[[Any], Any]:
        settings = {"plan": plan, "tables": tables, "target_id": TARGET, "verify_only": False}
        return partial(postgres.publish, **{**settings, **options})

    results["publish"] = [
        _session(modules, database, READER, publish(verify_only=True)),
        _session(modules, database, READER, publish()),
        _session(modules, database, WRITER, publish()),
        _session(modules, database, WRITER, publish()),
        _session(modules, database, READER, publish(verify_only=True)),
        _session(modules, database, WRITER, publish(verify_only=True)),
        _session(modules, database, WRITER, publish(target_id=OTHER_TARGET)),
    ]
    layout.published = _copied(database.state)
    results["published"] = {
        name: [table["rows"], table["sha256"]]
        for name, table in _catalogue(database.state)["tables"].items()
    }
    results["ledger"] = _ledger(database.state)

    def attempt(state: dict[str, Any], user: str, **options: Any) -> dict[str, Any]:
        other = _Database(layout.statements, state)
        other.busy = options.pop("busy", False)
        return _session(modules, other, user, publish(**options))

    def busy_connection(connection: Any) -> Any:
        connection.execute("SET LOCAL lock_timeout = '5000ms'")
        return publish()(connection)

    def autocommit(connection: Any) -> Any:
        connection.autocommit = True
        return publish()(connection)

    production = _Database(layout.statements, layout.initialized)
    results["refusals"] = {
        "target": attempt(layout.published, WRITER, target_id="prod-gdp"),
        "dev_target": attempt(layout.published, WRITER, target_id="neon-dev-"),
        "production_target": attempt(layout.published, WRITER, production=True),
        "production": _session(
            modules, production, WRITER, publish(target_id=PRODUCTION_TARGET, production=True)
        ),
        "inventory": attempt(layout.published, WRITER, tables=tables[:3]),
        "order": attempt(layout.published, WRITER, tables=tuple(reversed(tables))),
        "busy": attempt(layout.published, WRITER, busy=True),
        "busy_verify": attempt(layout.published, READER, busy=True, verify_only=True),
        "transaction": _session(
            modules, _Database(layout.statements, layout.published), WRITER, busy_connection
        ),
        "autocommit": _session(
            modules, _Database(layout.statements, layout.published), WRITER, autocommit
        ),
        "no_schema": attempt({"schemas": [], "tables": {}}, WRITER),
        "not_accepted": attempt(layout.initialized, READER, verify_only=True),
    }
    layout.production = production.state
    results["production_ledger"] = _ledger(production.state)

    def drifted(state: dict[str, Any], user: str, **options: Any) -> dict[str, Any]:
        """A publication or verification; an outcome as its digest if it succeeded."""
        session = attempt(state, user, **options)
        outcome = session["result"]
        return {**session, "result": outcome if isinstance(outcome, str) else _digest(outcome)}

    results["drifts"] = {
        name: [drifted(state, WRITER), drifted(state, READER, verify_only=True)]
        for name, state in _drifts(layout.published).items()
    }
    edited = _Database(layout.statements, _drifts(layout.published)["contract"])
    results["initialize_edited"] = [
        _session(modules, edited, ADMIN, initialize),
        _catalogue(edited.state)["tables"][f"{SCHEMA}.schema_contract"],
    ]
    return results


def reader_scenarios(modules: Any, layout: SimpleNamespace) -> dict[str, Any]:
    """Bounded queries and pages, and discovery and reads through the stand-in; refusals."""
    reader = modules.reader
    plan, tables = layout.plan, layout.tables
    rows = {item.artifact.spec.name: item.rows for item in tables}
    base = reader.PageQuery("country_economy_year", layout.vintage)
    sectors = reader.PageQuery("eurostat_sector_year", layout.vintage)
    replace = dataclasses.replace
    results: dict[str, Any] = {}
    changes: list[dict[str, Any]] = [
        {},
        {"table": "arbitrary_sql"},
        {"vintage_sha256": "latest"},
        {"vintage_sha256": layout.vintage.upper()},
        {"country_iso3": "PRT' OR 1=1"},
        {"country_iso3": "prt"},
        {"geo": "PT"},
        {"sector": "C"},
        {"level": "a64"},
        {"start_year": 1994},
        {"end_year": 2026},
        {"start_year": True},
        {"end_year": "2020"},
        {"start_year": 2020, "end_year": 2019},
        {"start_year": 2020, "end_year": 2020},
        {"limit": 0},
        {"limit": 101},
        {"limit": True},
        {"offset": -1},
        {"offset": 100_001},
        {"offset": 100_000},
        {"table": "eurostat_sector_year", "geo": "pt"},
        {"table": "eurostat_sector_year", "geo": "EU27_2020_LONGER_X"},
        {"table": "eurostat_sector_year", "level": "a11"},
        {"table": "eurostat_sector_year", "sector": "c"},
        {"table": "eurostat_sector_year", "geo": "EU27_2020", "level": "a10", "sector": "M_N"},
        {"table": "eurostat_concentration_year", "sector": "C"},
        {"table": "country_wealth_year", "level": "a10"},
    ]
    results["validate"] = [_result(modules, replace(base, **change).validate) for change in changes]
    first = rows["eurostat_sector_year"][0]
    queries = [
        replace(base, country_iso3="PRT", start_year=2022, end_year=2024, limit=2, offset=1),
        replace(base, table="country_wealth_year", country_iso3="BGR", end_year=1997, limit=3),
        replace(sectors, geo="PT", level="a64", limit=2, offset=3),
        replace(sectors, geo=first[1], sector=first[3], limit=3),
        replace(base, table="eurostat_concentration_year", limit=3, offset=4),
        replace(base, country_iso3="USA", offset=100_000),
    ]
    results["pages"] = [
        _result(modules, partial(query.page, rows[query.table])) for query in queries
    ]
    year = list(rows["country_economy_year"][0])
    year[1] = "2020"
    results["page_refusals"] = [
        _result(modules, partial(base.page, (tuple(year),))),
        _result(modules, partial(replace(base, limit=0).page, rows["country_economy_year"])),
    ]

    def construct(**options: Any) -> Any:
        settings = {"dsn": _dsn(READER), "target_id": TARGET, "tables": tables, **options}
        tables_given = settings.pop("tables")
        return _result(
            modules, lambda: type(reader.GDPReader(plan, tables_given, **settings)).__name__
        )

    results["constructor"] = [
        construct(),
        construct(dsn=" "),
        construct(target_id="prod-gdp"),
        construct(target_id=PRODUCTION_TARGET),
        construct(production=True),
        construct(production=True, target_id=PRODUCTION_TARGET),
        construct(tables=tables[:3]),
        construct(tables=tuple(reversed(tables))),
    ]

    def served(
        state: dict[str, Any], operation: str = "discover", query: Any = None, **options: Any
    ) -> dict[str, Any]:
        """A discovery or read; vintages as digests (the API's ``vintages`` holds one in full)."""
        database = _Database(layout.statements, state)
        database.refused = options.pop("refused", False)
        settings = {"dsn": _dsn(options.pop("user", READER)), "target_id": TARGET, **options}
        instance = reader.GDPReader(plan, tables, **settings)
        call = instance.discover if operation == "discover" else partial(instance.read, query)
        with _connected(modules, database):
            outcome = _result(modules, call)
        if isinstance(outcome, dict) and isinstance(outcome.get("vintage"), dict):
            outcome = {**outcome, "vintage": _digest(outcome["vintage"])}
        if isinstance(outcome, list):
            outcome = [_digest(item) for item in outcome]
        return {"result": outcome, "log": database.entries()}

    published, drifts = layout.published, _drifts(layout.published)
    page = replace(base, country_iso3="PRT", limit=2)
    wealth = replace(base, table="country_wealth_year", country_iso3="BGR", limit=1)
    results["discover"] = served(published)
    results["read"] = [
        served(published, "read", page),
        served(published, "read", wealth),
        served(published, "read", replace(sectors, geo="PT", limit=1, offset=5)),
        served(published, "read", replace(page, vintage_sha256="b" * 64)),
        served(published, "read", replace(page, geo="PT")),
    ]
    results["unavailable"] = {
        "not_accepted": served(layout.initialized),
        "not_accepted_read": served(layout.initialized, "read", page),
        "writer": served(published, user=WRITER),
        "admin": served(published, user=ADMIN),
        "refused": served(published, refused=True),
        "production": served(published, target_id=PRODUCTION_TARGET, production=True),
        "production_ledger": served(
            layout.production, target_id=PRODUCTION_TARGET, production=True
        ),
        **{name: served(state) for name, state in drifts.items()},
        "row_changed_read_other_table": served(drifts["row_changed"], "read", wealth),
        "row_changed_read": served(drifts["row_changed"], "read", page),
    }
    return results


def _response(response: Any) -> list[Any]:
    """A response's status and body, with a page's vintage as its digest.

    Of FastAPI's validation errors, the location, type and input: Pydantic words the messages.
    """
    body = response.json()
    if isinstance(body.get("detail"), list):
        body["detail"] = [
            {key: item[key] for key in ("loc", "type", "input")} for item in body["detail"]
        ]
    if isinstance(body.get("vintage"), dict):
        body["vintage"] = _digest(body["vintage"])
    return [response.status_code, body]


def api_scenarios(modules: Any, layout: SimpleNamespace) -> dict[str, Any]:
    """The loopback API's responses through FastAPI's test client, over the stand-in."""
    test_client = importlib.import_module("fastapi.testclient").TestClient
    prefix = "/v1/gdp-resilience"
    economy = f"{prefix}/tables/country_economy_year"
    vintage = {"vintage_sha256": layout.vintage}
    requests: list[tuple[str, str, dict[str, Any]]] = [
        ("GET", "/health", {}),
        ("GET", f"{prefix}/vintages", {}),
        ("GET", economy, {**vintage, "country_iso3": "PRT", "start_year": 2023, "limit": 1}),
        (
            "GET",
            f"{prefix}/tables/eurostat_sector_year",
            {**vintage, "geo": "PT", "level": "a64", "limit": 2, "offset": 3},
        ),
        ("GET", f"{prefix}/tables/eurostat_concentration_year", {**vintage, "offset": 9}),
        ("GET", f"{prefix}/tables/country_wealth_year", {**vintage, "limit": 1}),
        ("GET", economy, {}),
        ("GET", f"{prefix}/tables/invalid", vintage),
        ("GET", economy, {"vintage_sha256": "A" * 64}),
        ("GET", economy, {**vintage, "limit": 0}),
        ("GET", economy, {**vintage, "limit": 101}),
        ("GET", economy, {**vintage, "offset": -1}),
        ("GET", economy, {**vintage, "offset": 100_001}),
        ("GET", economy, {**vintage, "start_year": 1994}),
        ("GET", economy, {**vintage, "end_year": "latest"}),
        ("GET", economy, {**vintage, "geo": "PT"}),
        ("GET", economy, {**vintage, "country_iso3": "prt"}),
        ("GET", economy, {**vintage, "start_year": 2020, "end_year": 2019}),
        ("GET", economy, {"vintage_sha256": "b" * 64}),
        ("POST", f"{prefix}/vintages", {}),
        ("DELETE", economy, vintage),
        ("GET", f"{prefix}/unknown", {}),
    ]

    def responses(
        state: dict[str, Any], chosen: list[tuple[str, str, dict[str, Any]]], **options: Any
    ) -> dict[str, Any]:
        database = _Database(layout.statements, state)
        database.refused = options.pop("refused", False)
        instance = modules.reader.GDPReader(
            layout.plan, layout.tables, dsn=_dsn(READER), target_id=TARGET
        )
        client = test_client(modules.reader_api.create_app(instance))
        with _connected(modules, database):
            answered = [
                [method, path, params, *_response(client.request(method, path, params=params))]
                for method, path, params in chosen
            ]
            schema = client.get("/openapi.json").json()
        return {"responses": answered, "log": database.entries(), "openapi": schema}

    published = responses(layout.published, requests)
    schema = published.pop("openapi")
    drift = _drifts(layout.published)["row_changed"]
    unavailable = requests[1:3]
    return {
        "published": published,
        "row_changed": {
            key: value for key, value in responses(drift, unavailable).items() if key != "openapi"
        },
        "not_accepted": {
            key: value
            for key, value in responses(layout.initialized, unavailable).items()
            if key != "openapi"
        },
        "refused": {
            key: value
            for key, value in responses(layout.published, unavailable, refused=True).items()
            if key != "openapi"
        },
        "openapi": {
            "info": schema["info"],
            "paths": {
                path: {
                    method: [
                        [parameter["name"], parameter["in"], parameter.get("required", False)]
                        for parameter in operation.get("parameters", [])
                    ]
                    for method, operation in item.items()
                }
                for path, item in schema["paths"].items()
            },
        },
    }


def postgres_command_scenarios(
    modules: Any, scratch: Path, layout: SimpleNamespace
) -> dict[str, Any]:
    """``gdp-resilience-postgres``: preview, the stand-in's operations, and refusals."""
    gdp, cli = modules.gdp, modules.postgres_cli
    selection = [
        "--target-id",
        TARGET,
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--silver-receipt",
        str(layout.silver_receipt),
        "--silver-root",
        str(layout.work / "silver"),
        "--gold-receipt",
        str(layout.gold_receipt),
        "--gold-root",
        str(layout.work / "gold"),
        "--vintage-sha256",
        layout.vintage,
    ]
    other = [*selection[:-1], "a" * 64]
    database = _Database(layout.statements)

    def run(argv: list[str], environ: dict[str, str] | None = None) -> dict[str, Any]:
        start = len(database.log)
        result = gdp._run(partial(cli.main, argv, environ=environ or {}), scratch)
        return {**result, "log": database.entries(start)}

    with gdp._command_line(), _connected(modules, database):
        results: dict[str, Any] = {
            "preview": run(["preview", *selection]),
            "init_schema": run(["init-schema", "--target-id", TARGET], DSNS),
            "init_schema_again": run(["init-schema", "--target-id", TARGET], DSNS),
            "apply": run(["apply", *selection], DSNS),
            "replay": run(["apply", *selection], DSNS),
            "verify": run(["verify", *selection], DSNS),
            "other_target": run(
                ["apply", *[OTHER_TARGET if v == TARGET else v for v in selection]], DSNS
            ),
        }
        layout.command_ledger = _ledger(database.state)
        database.refused = True
        results["refused"] = run(["verify", *selection], DSNS)
        database.refused = False
        results["refusals"] = [
            run(["preview", "--target-id", "prod-gdp"]),
            run(["preview", "--target-id", "neon-dev-Example"]),
            run(["preview", "--target-id", TARGET]),
            run(["apply", *selection[:4]]),
            run(["preview", *other]),
            run(["preview", *selection[:-1], "latest"]),
            run(["apply", *selection]),
            run(["verify", *selection], {"DPL_GDP_POSTGRES_READER_DSN": " "}),
            run(["init-schema", "--target-id", TARGET]),
            run(
                ["init-schema", "--target-id", TARGET],
                {"DPL_GDP_POSTGRES_WRITER_DSN": _dsn(WRITER)},
            ),
            run(["drop", "--target-id", TARGET]),
            run(["preview"]),
            run(["preview", "--target-i", TARGET]),
        ]
    return results


def reader_command_scenarios(
    modules: Any, scratch: Path, layout: SimpleNamespace
) -> dict[str, Any]:
    """``gdp-resilience-serve``: the app it serves, on which address, and what it refuses."""
    gdp, cli = modules.gdp, modules.reader_cli
    test_client = importlib.import_module("fastapi.testclient").TestClient
    uvicorn = importlib.import_module("uvicorn")
    selection = [
        "--vintage-sha256",
        layout.vintage,
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--silver-receipt",
        str(layout.silver_receipt),
        "--silver-root",
        str(layout.work / "silver"),
        "--gold-receipt",
        str(layout.gold_receipt),
        "--gold-root",
        str(layout.work / "gold"),
    ]
    local = ["--target-id", TARGET, *selection]
    production = [
        "--production",
        "--target-id",
        PRODUCTION_TARGET,
        "--db-host",
        PRODUCTION_HOST,
        "--db-name",
        DATABASE,
        *selection,
    ]
    production_dsn = _dsn(READER, PRODUCTION_HOST, sslmode="verify-full")
    served: list[Any] = []

    def capture(app: Any, **settings: Any) -> None:
        served.append([app, settings])

    def run(
        argv: list[str], environ: dict[str, str] | None = None, state: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        served.clear()
        database = _Database(layout.statements, state or layout.published)
        with _environment(environ), _connected(modules, database):
            result = gdp._run(partial(cli.main, argv), scratch)
            if served:
                app, settings = served[-1]
                client = test_client(app)
                result["served"] = {
                    "settings": settings,
                    "app": type(app).__name__,
                    "health": _response(client.get("/health")),
                    "vintages": _response(client.get("/v1/gdp-resilience/vintages")),
                }
                status, body = result["served"]["vintages"]
                result["served"]["vintages"] = [status, _digest(body) if status == 200 else body]
        return {**result, "log": database.entries()}

    reader_dsn = {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER)}
    production_environ = {"DPL_PRODUCTION_READER_DSN": production_dsn}
    with gdp._command_line(), gdp._patched(uvicorn, run=capture):
        results: dict[str, Any] = {
            "serve": run(local, reader_dsn),
            "serve_port": run([*local, "--port", "8002"], reader_dsn),
            "serve_writer": run(local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(WRITER)}),
            "production": run(production, production_environ, layout.production),
            "production_local_ledger": run([*production, "--port", "65535"], production_environ),
        }
        refusals = [
            run([*local, "--port", "0"], reader_dsn),
            run([*local, "--port", "65536"], reader_dsn),
            run([*production[:3], *selection], reader_dsn),
            run([*local, "--db-host", PRODUCTION_HOST], reader_dsn),
            run([*local, "--db-name", DATABASE], reader_dsn),
            run(local),
            run(local, {"DPL_GDP_POSTGRES_READER_DSN": " "}),
            run(local, {"DPL_PRODUCTION_READER_DSN": production_dsn}),
            run([*local[:-2], "--vintage-sha256", "a" * 64], reader_dsn),
            run(["--target-id", "prod-gdp", *selection], reader_dsn),
            run(["--target-id", PRODUCTION_TARGET, *selection], reader_dsn),
            run(production, reader_dsn),
            run(production, {"DPL_PRODUCTION_READER_DSN": _dsn(READER, PRODUCTION_HOST)}),
            run(
                [*production[:2], "local-example-gdp", *production[3:]],
                production_environ,
            ),
            run(local[:2], reader_dsn),
        ]
        with _uninstalled(modules, "uvicorn"):
            refusals.append(run(local, reader_dsn))
        with _uninstalled(modules, "fastapi"):
            refusals.append(run(local, reader_dsn))
        results["refusals"] = refusals
    return results


def deploy_command_scenarios(
    modules: Any, scratch: Path, layout: SimpleNamespace
) -> dict[str, Any]:
    """``gdp-resilience-deploy``: schema, publication and verification on the stand-in; refusals."""
    gdp, cli = modules.gdp, modules.deploy_cli
    source = layout.source
    selection = ["--prepared-receipt", str(layout.prepared), "--vintage-sha256", layout.vintage]
    target = ["--target-id", TARGET, "--db-host", HOST, "--db-name", DATABASE]
    database = _Database(layout.statements)
    manifests = layout.work / "manifests"
    before = {path.name for path in manifests.iterdir()}

    def run(argv: list[str], environ: dict[str, str] | None = None) -> dict[str, Any]:
        start = len(database.log)
        result = gdp._run(partial(cli.main, argv, environ=environ or {}), scratch)
        stdout = result["stdout"]
        if isinstance(stdout, dict) and isinstance(stdout.get("acceptance"), dict):
            result["stdout"] = {**stdout, "acceptance": _digest(stdout["acceptance"])}
        return {**result, "log": database.entries(start)}

    scope = layout.original
    narrow = ["--sources", str(scope.sources), "--handoff-dir", str(scope.handoffs)]
    with gdp._command_line(), _connected(modules, database), _stages(modules, scratch, "f"):
        results: dict[str, Any] = {
            "init_schema": run(["init-schema", *target], DSNS),
            "init_schema_again": run(["init-schema", *target], DSNS),
            "verify_before": run(["verify", *source, *selection, *target], DSNS),
            "publish": run(["publish", *source, *selection, *target], DSNS),
            "verify": run(["verify", *source, *selection, *target], DSNS),
            "replay": run(["publish", *source, *selection, *target], DSNS),
        }
        database.endpoint = ("127.0.0.2", DATABASE, 5432)
        results["endpoint"] = run(["init-schema", *target], DSNS)
        database.endpoint = (HOST, DATABASE, 5432)
        results["refusals"] = [
            run(["plan"]),
            run(["plan", *source[:4]]),
            run(["plan", *source]),
            run(["plan", *source, "--backend", "s3"]),
            run(["plan", *source, "--backend", "r2", "--object-root", str(scratch / "objects")]),
            run(["plan", *source, "--backend", "r2"]),
            run(
                [
                    "plan",
                    *source,
                    "--backend",
                    "r2",
                    "--r2-bucket",
                    "Example_Bucket",
                    "--r2-endpoint",
                    ENDPOINT,
                ]
            ),
            run(["plan", *source, "--backend", "local", "--r2-bucket", BUCKET]),
            run(["plan", *narrow, "--work-root", str(scratch / "ow"), "--backend", "local"]),
            run(["prepare", *narrow, "--work-root", str(scratch / "ow"), "--backend", "local"]),
            run(
                [
                    "prepare",
                    *source,
                    "--backend",
                    "r2",
                    "--r2-bucket",
                    BUCKET,
                    "--r2-endpoint",
                    ENDPOINT,
                ]
            ),
            run(["preview", *source]),
            run(["preview", *source, "--prepared-receipt", str(layout.prepared)]),
            run(["preview", *source, *selection[:2], "--vintage-sha256", "a" * 64]),
            run(["publish", *source, *selection]),
            run(["publish", *source, *selection, *target[:4]]),
            run(["publish", *source, *selection, *target]),
            run(
                [
                    "verify",
                    *source,
                    *selection,
                    "--target-id",
                    TARGET,
                    "--db-host",
                    "db.example.org",
                    "--db-name",
                    DATABASE,
                ],
                DSNS,
            ),
            run(["publish", *source, *selection, *target, "--db-port", "5433"], DSNS),
            run(["init-schema"]),
            run(["init-schema", *target]),
            run(["init-schema", "--target-id", "prod-gdp", *target[2:]], DSNS),
            run(["destroy", *source]),
            run(["plan", *source, "--backend", "local", "--work-roo", str(layout.work)]),
        ]
    written = sorted(path for path in manifests.iterdir() if path.name not in before)
    results["receipts"] = {path.name: gdp._digest(path.read_bytes()) for path in written}
    publication, verification = (
        json.loads(next(path for path in written if label in path.name).read_bytes())
        for label in ("_publication_", "_verification_")
    )
    verification["acceptance"] = _digest(verification["acceptance"])
    results["receipt_examples"] = [publication, verification]
    results["ledger"] = _ledger(database.state)
    results["same_ledger_as_postgres_command"] = results["ledger"] == layout.command_ledger
    return results


def deploy_module_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """The deployment's storage and database targets, evidence selection and their refusals."""
    gdp, deploy = modules.gdp, modules.deploy
    results: dict[str, Any] = {}
    original = layout.original
    inputs = deploy.Inputs(layout.sources, layout.handoffs, layout.work)
    narrow = deploy.Inputs(original.sources, original.handoffs, scratch / "ow")
    results["preflight"] = [
        len(inputs.preflight()),
        inputs.manifests == layout.work / "manifests",
        _result(modules, narrow.preflight),
    ]
    storage = deploy.StorageTarget
    objects = scratch / "objects"
    calls: list[Any] = []

    def from_boto3(**settings: Any) -> str:
        calls.append(sorted(settings.items()))
        return "example-store"

    keys = {"AWS_ACCESS_KEY_ID": "example-key-id", "AWS_SECRET_ACCESS_KEY": "example-secret"}
    r2 = storage("r2", objects, BUCKET, ENDPOINT)
    describe = [
        storage("local", objects),
        storage("local", objects, BUCKET),
        storage("local", objects, None, ENDPOINT),
        r2,
        storage("r2", objects, BUCKET, ENDPOINT.replace(".r2.", ".eu.r2.")),
        storage("r2", objects, BUCKET, ENDPOINT.replace(".r2.", ".fedramp.r2.")),
        storage("r2", objects, BUCKET, ENDPOINT.replace("https", "http")),
        storage("r2", objects, BUCKET, ENDPOINT + "/"),
        storage("r2", objects, "Example_Bucket", ENDPOINT),
        storage("r2", objects, "ab", ENDPOINT),
        storage("r2", objects, None, ENDPOINT),
        storage("r2", objects, BUCKET, None),
        storage("s3", objects, BUCKET, ENDPOINT),
    ]
    results["storage"] = [_result(modules, item.describe, scratch) for item in describe]
    with gdp._patched(deploy, S3BlobStore=SimpleNamespace(from_boto3=from_boto3)):
        results["stores"] = [
            _result(modules, lambda: type(storage("local", objects).store({})).__name__),
            _result(modules, partial(r2.store, keys)),
            _result(modules, partial(r2.store, {})),
            _result(modules, partial(r2.store, {"AWS_ACCESS_KEY_ID": "example-key-id"})),
            _result(modules, partial(r2.store, {**keys, "AWS_SESSION_TOKEN": "example-token"})),
            _result(modules, partial(storage("r2", objects, BUCKET).store, keys)),
        ]
    results["store_calls"] = calls
    target = deploy.DatabaseTarget
    targets = [
        target(TARGET, HOST, DATABASE),
        target(TARGET, "localhost", DATABASE),
        target(TARGET, "db.example.org", DATABASE),
        target("prod-gdp", HOST, DATABASE),
        target(TARGET, HOST, DATABASE, production=True),
        target(PRODUCTION_TARGET, PRODUCTION_HOST, DATABASE, production=True),
        target(PRODUCTION_TARGET, PRODUCTION_HOST, DATABASE),
        target("neon-dev-example", PRODUCTION_HOST, DATABASE),
        target("neon-dev-example", "example-pooler.neon.tech", DATABASE),
        target("neon-dev-example", PRODUCTION_HOST, DATABASE, 6543),
        target("neon-dev-example", "example.neon.tech.example.org", DATABASE),
        target(TARGET, HOST, "example gdp"),
        target(TARGET, HOST, DATABASE, 0),
        target(TARGET, HOST, DATABASE, 65536),
    ]
    results["targets"] = [_result(modules, item.validate) for item in targets]
    local, neon = targets[0], targets[7]
    production = targets[5]
    neon_dsn = _dsn(READER, PRODUCTION_HOST, sslmode="verify-full")
    dsn_cases: list[tuple[Any, dict[str, str], str]] = [
        (local, DSNS, "READER"),
        (local, DSNS, "WRITER"),
        (local, DSNS, "ADMIN"),
        (local, DSNS, "OWNER"),
        (local, {}, "READER"),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": "host='unterminated"}, "READER"),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER, "localhost")}, "READER"),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER).replace("5432", "5433")}, "READER"),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER).replace(DATABASE, "other")}, "READER"),
        (
            local,
            {"DPL_GDP_POSTGRES_READER_DSN": f"host={HOST} port=5432 dbname={DATABASE}"},
            "READER",
        ),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER, service="example")}, "READER"),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER, hostaddr=HOST)}, "READER"),
        (local, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER, options="-cwork_mem=1MB")}, "READER"),
        (local, {**DSNS, "PGSERVICE": "example"}, "READER"),
        (local, {**DSNS, "PGHOSTADDR": HOST}, "READER"),
        (local, {**DSNS, "PGOPTIONS": "-cwork_mem=1MB"}, "READER"),
        (local, {**DSNS, "PGOPTIONS": ""}, "READER"),
        (neon, {"DPL_GDP_POSTGRES_READER_DSN": neon_dsn}, "READER"),
        (neon, {"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER, PRODUCTION_HOST)}, "READER"),
        (production, {"DPL_PRODUCTION_READER_DSN": neon_dsn}, "READER"),
        (production, {"DPL_GDP_POSTGRES_READER_DSN": neon_dsn}, "READER"),
        (targets[2], DSNS, "READER"),
    ]
    results["dsn"] = [
        _result(modules, partial(item.dsn, environ, role)) for item, environ, role in dsn_cases
    ]
    manifests = layout.work / "manifests"
    prepared = json.loads(layout.prepared.read_bytes())
    receipt_path = deploy._receipt_path
    results["receipt_path"] = [
        _result(
            modules,
            partial(
                receipt_path,
                inputs,
                prepared["silver_receipt"],
                "gdp_resilience_silver_",
                prepared["silver_receipt_sha256"],
            ),
            scratch,
        ),
        _result(modules, partial(receipt_path, inputs, None, "gdp_resilience_silver_", None)),
        _result(
            modules,
            partial(
                receipt_path,
                inputs,
                "../" + prepared["silver_receipt"],
                "gdp_resilience_silver_",
                prepared["silver_receipt_sha256"],
            ),
        ),
        _result(
            modules,
            partial(
                receipt_path,
                inputs,
                prepared["silver_receipt"],
                "gdp_resilience_gold_",
                prepared["silver_receipt_sha256"],
            ),
        ),
        _result(
            modules,
            partial(
                receipt_path, inputs, prepared["silver_receipt"], "gdp_resilience_silver_", "0" * 64
            ),
        ),
        _result(
            modules,
            partial(
                receipt_path, inputs, prepared["silver_receipt"], "gdp_resilience_silver_", None
            ),
        ),
        _result(
            modules,
            partial(
                receipt_path,
                inputs,
                "gdp_resilience_silver_" + "0" * 32 + ".json",
                "gdp_resilience_silver_",
                "0" * 64,
            ),
            scratch,
        ),
    ]
    edited = manifests / f"gdp_deploy_prepared_{'f' * 32}.json"

    def selection(path: Path, vintage: str) -> list[Any]:
        plan, receipt = deploy.selected_publication(inputs, path, vintage)
        return [plan.vintage, receipt == prepared]

    def select(document: Any, vintage: str = layout.vintage) -> Any:
        edited.write_bytes(gdp._json(document))
        try:
            return _result(modules, partial(selection, edited, vintage), scratch)
        finally:
            edited.unlink()

    outside = scratch / layout.prepared.name
    shutil.copyfile(layout.prepared, outside)
    misnamed = manifests / "gdp_deploy_prepared_latest.json"
    shutil.copyfile(layout.prepared, misnamed)
    results["select"] = [
        _result(modules, partial(selection, layout.prepared, layout.vintage)),
        _result(modules, partial(selection, outside, layout.vintage)),
        _result(modules, partial(selection, misnamed, layout.vintage)),
        select(prepared),
        select(prepared, "b" * 64),
        select(gdp._changed(prepared, ("schema_version",), 2)),
        select(gdp._changed(prepared, ("status",), "published")),
        select(gdp._changed(prepared, ("vintage_sha256",), "b" * 64)),
        select(gdp._changed(prepared, ("source_inventory_sha256",), "0" * 64)),
        select(gdp._changed(prepared, ("handoffs", gdp.A10), "0" * 64)),
        select(gdp._changed(prepared, ("bronze_objects",), 52)),
        select(gdp._changed(prepared, ("bronze_bytes",), TOTAL_BYTES - 1)),
        select(gdp._changed(prepared, ("silver_receipt",), "silver.json")),
        select(gdp._changed(prepared, ("silver_receipt_sha256",), "0" * 64)),
        select(gdp._changed(prepared, ("gold_receipt",), prepared["silver_receipt"])),
        select(gdp._changed(prepared, ("gold_receipt_sha256",), "0" * 64)),
        select(gdp._changed(prepared, ("silver_receipt",))),
    ]
    misnamed.unlink()
    rows = [
        {"dataset_id": dataset, "bytes_verified": 0, "files_published": 0, "files_reused": count}
        for dataset, count in {gdp.WDI: 25, gdp.CWON: 16, gdp.A10: 7, gdp.A64: 5}.items()
    ]
    rows[0]["bytes_verified"] = TOTAL_BYTES

    def bronze(changed: list[dict[str, Any]], replay: bool) -> Any:
        return _result(modules, partial(deploy._check_bronze, changed, replay=replay))

    first = [{**rows[0], "files_published": 20, "files_reused": 5}, *rows[1:]]
    results["bronze"] = [
        bronze(rows, True),
        bronze(rows, False),
        bronze(first, False),
        bronze(first, True),
        bronze(rows[:3], False),
        bronze([*rows[:3], rows[0]], False),
        bronze([*rows, rows[0]], False),
        bronze([{**rows[0], "bytes_verified": TOTAL_BYTES - 1}, *rows[1:]], False),
        bronze([{**rows[0], "files_reused": 24}, *rows[1:]], False),
        bronze([{**rows[0], "files_reused": 26}, *rows[1:]], True),
    ]

    def deployed(
        environ: dict[str, str], state: dict[str, Any] | None = None, **options: Any
    ) -> dict[str, Any]:
        database = _Database(layout.statements, state or layout.published)
        database.endpoint = options.pop("endpoint", database.endpoint)
        receipt = options.pop("receipt", layout.prepared)
        verify_only = options.pop("verify_only", False)
        call = partial(
            deploy.deploy_database,
            inputs,
            receipt,
            layout.vintage,
            local,
            environ,
            verify_only=verify_only,
        )
        with _connected(modules, database), _stages(modules, scratch, "a"):
            outcome = _result(modules, call, scratch)
        if isinstance(outcome, dict):
            outcome = {**outcome, "acceptance": _digest(outcome["acceptance"])}
        return {"result": outcome, "log": database.entries()}

    tables_edited = manifests / f"gdp_deploy_prepared_{'a' * 32}.json"
    tables_edited.write_bytes(
        gdp._json(gdp._changed(prepared, ("tables", "country_economy_year", "rows"), 1))
    )
    drifts = _drifts(layout.published)
    results["deploy_database"] = {
        "published": deployed(DSNS),
        "verify": deployed(DSNS, verify_only=True),
        "verify_not_accepted": deployed(DSNS, layout.initialized, verify_only=True),
        "tables": deployed(DSNS, receipt=tables_edited),
        "same_login": deployed({**DSNS, "DPL_GDP_POSTGRES_WRITER_DSN": _dsn(READER)}),
        "reader_is_writer": deployed({**DSNS, "DPL_GDP_POSTGRES_READER_DSN": _dsn(WRITER)}),
        "reader_is_admin": deployed({**DSNS, "DPL_GDP_POSTGRES_READER_DSN": _dsn(ADMIN)}),
        "writer_is_admin": deployed({**DSNS, "DPL_GDP_POSTGRES_WRITER_DSN": _dsn(ADMIN)}),
        "no_writer": deployed({"DPL_GDP_POSTGRES_READER_DSN": _dsn(READER)}),
        "no_reader": deployed({"DPL_GDP_POSTGRES_WRITER_DSN": _dsn(WRITER)}),
        "writer_login_update": deployed(DSNS, drifts["writer_login_update"]),
        "reader_login_insert": deployed(DSNS, drifts["reader_login_insert"]),
        "endpoint": deployed(DSNS, endpoint=("127.0.0.2", DATABASE, 5432)),
        "endpoint_port": deployed(DSNS, endpoint=(HOST, DATABASE, 5433)),
        "ledger": deployed(DSNS, drifts["ledger"]),
        "row_changed": deployed(DSNS, drifts["row_changed"]),
    }
    tables_edited.unlink()
    return results


def umbrella_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """The three commands through the command dispatcher, by their lab names."""
    gdp = modules.gdp
    commands = [
        ["gdp-resilience-postgres", "preview", "--target-id", "prod-gdp"],
        ["gdp-resilience-serve", "--target-id", TARGET, "--vintage-sha256", layout.vintage],
        ["gdp-resilience-deploy", "plan"],
        ["gdp-resilience-deploy", "plan", *layout.source, "--backend", "local"],
    ]
    with gdp._command_line():
        return {
            "commands": [
                gdp._run(partial(modules.umbrella.main, command), scratch) for command in commands
            ]
        }


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario in order: each one reads what the ones before it prepared."""
    scratch = scratch.resolve()
    results: dict[str, Any] = {
        "constants": constant_scenarios(modules),
        "contract": contract_scenarios(modules),
    }
    with _environment(), _gold_rows(modules):
        layout = _deployment(modules, scratch)
        results["deploy"] = deploy_scenarios(modules, scratch, layout)
        results["publication"] = publication_scenarios(modules, scratch, layout)
        results["database"] = database_scenarios(modules, layout)
        results["reader"] = reader_scenarios(modules, layout)
        results["api"] = api_scenarios(modules, layout)
        results["postgres_command"] = postgres_command_scenarios(modules, scratch, layout)
        results["reader_command"] = reader_command_scenarios(modules, scratch, layout)
        results["deploy_command"] = deploy_command_scenarios(modules, scratch, layout)
        results["deploy_module"] = deploy_module_scenarios(modules, scratch, layout)
        results["umbrella"] = umbrella_scenarios(modules, scratch, layout)
    schema = {" ".join(statement.split()) for statement in modules.postgres.schema_statements()}
    results["statements"] = sorted(layout.statements - schema)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "api": {
        "not_accepted": {
            "log": "90 12d2728a36a14bb77f7191e04ab72260d124422dbbbc7b4b6bcadeb9e150e139",
            "responses": [
                [
                    "GET",
                    "/v1/gdp-resilience/vintages",
                    {},
                    200,
                    {
                        "vintages": [],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "country_iso3": "PRT",
                        "limit": 1,
                        "start_year": 2023,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    404,
                    {
                        "detail": "Requested GDP vintage is unavailable.",
                    },
                ],
            ],
        },
        "openapi": {
            "info": {
                "title": "GDP resilience research reader",
                "version": "1.0.0",
            },
            "paths": {
                "/health": {
                    "get": [],
                },
                "/v1/gdp-resilience/tables/{table}": {
                    "get": [
                        [
                            "table",
                            "path",
                            True,
                        ],
                        [
                            "vintage_sha256",
                            "query",
                            True,
                        ],
                        [
                            "country_iso3",
                            "query",
                            False,
                        ],
                        [
                            "geo",
                            "query",
                            False,
                        ],
                        [
                            "level",
                            "query",
                            False,
                        ],
                        [
                            "sector",
                            "query",
                            False,
                        ],
                        [
                            "start_year",
                            "query",
                            False,
                        ],
                        [
                            "end_year",
                            "query",
                            False,
                        ],
                        [
                            "limit",
                            "query",
                            False,
                        ],
                        [
                            "offset",
                            "query",
                            False,
                        ],
                    ],
                },
                "/v1/gdp-resilience/vintages": {
                    "get": [],
                },
            },
        },
        "published": {
            "log": "233 17665c79c30cec0be831a98b09fb71bb9871954d7e4e18752bdf11e07d48e53a",
            "responses": [
                [
                    "GET",
                    "/health",
                    {},
                    200,
                    {
                        "status": "ok",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/vintages",
                    {},
                    200,
                    {
                        "vintages": [
                            {
                                "accepted_at": "2026-12-07T12:00:02+00:00",
                                "gold_receipt_sha256": (
                                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229"
                                    "f5550d4f"
                                ),
                                "inputs": [
                                    {
                                        "dataset_id": (
                                            "world-bank-cwon-2024-gdp-resilience-2026-11-26"
                                        ),
                                        "manifest_sha256": (
                                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71"
                                            "dd57c05099e79f40"
                                        ),
                                        "registry_commit": (
                                            "1111111111111111111111111111111111111111"
                                        ),
                                        "rows": 6006,
                                        "sha256": (
                                            "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306"
                                            "a44a19ad20e05944"
                                        ),
                                        "table": "cwon_observations",
                                    },
                                    {
                                        "dataset_id": "eurostat-services-energy-time",
                                        "manifest_sha256": (
                                            "64eec02c699691e278c59422f229854dee16fe4d85389925"
                                            "feac539013df6015"
                                        ),
                                        "registry_commit": (
                                            "2222222222222222222222222222222222222222"
                                        ),
                                        "rows": 216,
                                        "sha256": (
                                            "e62953b56c32976898a10a4dba711684211fbcaeeebef689"
                                            "f082b378e7fc5bcc"
                                        ),
                                        "table": "nama_10_a10",
                                    },
                                    {
                                        "dataset_id": "eurostat-services-energy-time",
                                        "manifest_sha256": (
                                            "64eec02c699691e278c59422f229854dee16fe4d85389925"
                                            "feac539013df6015"
                                        ),
                                        "registry_commit": (
                                            "2222222222222222222222222222222222222222"
                                        ),
                                        "rows": 48,
                                        "sha256": (
                                            "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d"
                                            "07e31a768dca35d6"
                                        ),
                                        "table": "nama_10_a10_e",
                                    },
                                    {
                                        "dataset_id": "eurostat-services-relative-prices",
                                        "manifest_sha256": (
                                            "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde3"
                                            "15dd8eda1617bdf2"
                                        ),
                                        "registry_commit": (
                                            "3333333333333333333333333333333333333333"
                                        ),
                                        "rows": 200,
                                        "sha256": (
                                            "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c0"
                                            "25d1b33c39d0971e"
                                        ),
                                        "table": "nama_10_a64",
                                    },
                                    {
                                        "dataset_id": "eurostat-services-relative-prices",
                                        "manifest_sha256": (
                                            "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde3"
                                            "15dd8eda1617bdf2"
                                        ),
                                        "registry_commit": (
                                            "3333333333333333333333333333333333333333"
                                        ),
                                        "rows": 50,
                                        "sha256": (
                                            "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a"
                                            "1506961f07e6d4f7"
                                        ),
                                        "table": "nama_10_a64_e",
                                    },
                                    {
                                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                                        "manifest_sha256": (
                                            "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0"
                                            "a09470fbf27f9b98"
                                        ),
                                        "registry_commit": (
                                            "1111111111111111111111111111111111111111"
                                        ),
                                        "rows": 8184,
                                        "sha256": (
                                            "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594"
                                            "cc809f25e20664f8"
                                        ),
                                        "table": "wdi_observations",
                                    },
                                ],
                                "model_version": 1,
                                "schema_sha256": (
                                    "f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c"
                                    "483c07fa"
                                ),
                                "source_attribution": [
                                    {
                                        "citation": (
                                            "Example publisher, eurostat-services-energy-time"
                                            " (2026)"
                                        ),
                                        "dataset_id": "eurostat-services-energy-time",
                                        "license_name": "CC-BY-4.0",
                                        "license_url": (
                                            "https://creativecommons.org/licenses/by/4.0/"
                                        ),
                                        "registry_commit": (
                                            "2222222222222222222222222222222222222222"
                                        ),
                                        "source": {
                                            "publisher": "Example publisher",
                                            "retrieved_at": "2026-11-26",
                                            "snapshot": "2026-11-26",
                                            "url": (
                                                "https://example.org/eurostat-services-energy-time"
                                            ),
                                        },
                                    },
                                    {
                                        "citation": (
                                            "Example publisher, eurostat-services-relative-pr"
                                            "ices (2026)"
                                        ),
                                        "dataset_id": "eurostat-services-relative-prices",
                                        "license_name": "CC-BY-4.0",
                                        "license_url": (
                                            "https://creativecommons.org/licenses/by/4.0/"
                                        ),
                                        "registry_commit": (
                                            "3333333333333333333333333333333333333333"
                                        ),
                                        "source": {
                                            "publisher": "Example publisher",
                                            "retrieved_at": "2026-11-26",
                                            "snapshot": "2026-11-26",
                                            "url": (
                                                "https://example.org/eurostat-services-relati"
                                                "ve-prices"
                                            ),
                                        },
                                    },
                                    {
                                        "citation": (
                                            "Example publisher, world-bank-cwon-2024-gdp-resi"
                                            "lience-2026-11-26 (2026)"
                                        ),
                                        "dataset_id": (
                                            "world-bank-cwon-2024-gdp-resilience-2026-11-26"
                                        ),
                                        "license_name": "CC-BY-4.0",
                                        "license_url": (
                                            "https://creativecommons.org/licenses/by/4.0/"
                                        ),
                                        "registry_commit": (
                                            "1111111111111111111111111111111111111111"
                                        ),
                                        "source": {
                                            "publisher": "Example publisher",
                                            "retrieved_at": "2026-11-26",
                                            "snapshot": "2026-11-26",
                                            "url": (
                                                "https://example.org/world-bank-cwon-2024-gdp"
                                                "-resilience-2026-11-26"
                                            ),
                                        },
                                    },
                                    {
                                        "citation": (
                                            "Example publisher, world-bank-wdi-gdp-resilience"
                                            "-2026-11-26 (2026)"
                                        ),
                                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                                        "license_name": "CC-BY-4.0",
                                        "license_url": (
                                            "https://creativecommons.org/licenses/by/4.0/"
                                        ),
                                        "registry_commit": (
                                            "1111111111111111111111111111111111111111"
                                        ),
                                        "source": {
                                            "publisher": "Example publisher",
                                            "retrieved_at": "2026-11-26",
                                            "snapshot": "2026-11-26",
                                            "url": (
                                                "https://example.org/world-bank-wdi-gdp-resil"
                                                "ience-2026-11-26"
                                            ),
                                        },
                                    },
                                ],
                                "sql_sha256": {
                                    "country_economy_year": (
                                        "fe0053605220ecc998c89f4e58635e29b9362d91bd58dc9430ab"
                                        "9bceaf078a4d"
                                    ),
                                    "country_wealth_year": (
                                        "6913d52541556f25d9de5929cdbccd964c86d3f46e7f69fc3c9c"
                                        "e36d436ed7a8"
                                    ),
                                    "eurostat_concentration_year": (
                                        "18a640cefeef439f2bc7a82516a0f304b1e5215add62890c05f8"
                                        "7d335399a495"
                                    ),
                                    "eurostat_sector_year": (
                                        "b027f7e9b8dfaf79a9a1912abdc83fea50db35bb1b66f4c85a73"
                                        "1588b858a5d9"
                                    ),
                                },
                                "tables": {
                                    "country_economy_year": {
                                        "content_sha256": (
                                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb252"
                                            "86af784e73b224e1"
                                        ),
                                        "parquet_sha256": (
                                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98"
                                            "ea1fad8a63b64d1a"
                                        ),
                                        "rows": 1023,
                                    },
                                    "country_wealth_year": {
                                        "content_sha256": (
                                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b0245413"
                                            "54377409c0026390"
                                        ),
                                        "parquet_sha256": (
                                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f64"
                                            "93a749f16b645ed5"
                                        ),
                                        "rows": 858,
                                    },
                                    "eurostat_concentration_year": {
                                        "content_sha256": (
                                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5"
                                            "d10a33ccbdb00ad6"
                                        ),
                                        "parquet_sha256": (
                                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f1"
                                            "79fb5286a325f2da"
                                        ),
                                        "rows": 10,
                                    },
                                    "eurostat_sector_year": {
                                        "content_sha256": (
                                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f"
                                            "34643171577b7514"
                                        ),
                                        "parquet_sha256": (
                                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c"
                                            "1f8aa4ec98d8df69"
                                        ),
                                        "rows": 168,
                                    },
                                },
                                "target_id": "local-example-gdp",
                                "vintage_sha256": (
                                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f9988"
                                    "62771d55"
                                ),
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "country_iso3": "PRT",
                        "limit": 1,
                        "start_year": 2023,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    200,
                    {
                        "limit": 1,
                        "offset": 0,
                        "rows": [
                            {
                                "agriculture_pct_gdp": 7.25,
                                "country_iso3": "PRT",
                                "effective_four_sectors": 1.6758730759866909,
                                "effective_three_sectors": 1.611151565588266,
                                "gdp_ppp_intl_dollars": 1721875000000.0,
                                "gdp_ppp_per_capita_intl_dollars": 45673.07692307692,
                                "hhi_four_sectors": 0.5967038997933884,
                                "hhi_three_broad_sectors": 0.6206740702479339,
                                "indicators_absent": 0,
                                "indicators_explicit_null": 0,
                                "indicators_observed": 8,
                                "industry_pct_gdp": 70.6875,
                                "manufacturing_pct_gdp": 40.78125,
                                "nominal_gdp_per_capita_usd": 24038.46153846154,
                                "nominal_gdp_usd": 906250000000.0,
                                "nonmanufacturing_industry_pct_gdp": 29.90625,
                                "population": 37700000.0,
                                "population_presence": "observed",
                                "real_gdp_2015_usd": 815625000000.0,
                                "real_gdp_per_capita_2015_usd": 21634.615384615383,
                                "real_gdp_per_capita_yoy_pct": 0.0,
                                "real_gdp_presence": "observed",
                                "real_gdp_yoy_pct": 3.571428571428581,
                                "sector_sum_pct_gdp": 319.0,
                                "services_pct_gdp": 241.0625,
                                "unallocated_pct_gdp": -219.0,
                                "vintage_sha256": (
                                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f9988"
                                    "62771d55"
                                ),
                                "year": 2023,
                            },
                        ],
                        "table": "country_economy_year",
                        "total": 3,
                        "vintage": (
                            "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b"
                        ),
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/eurostat_sector_year",
                    {
                        "geo": "PT",
                        "level": "a64",
                        "limit": 2,
                        "offset": 3,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    200,
                    {
                        "limit": 2,
                        "offset": 3,
                        "rows": [
                            {
                                "geo": "PT",
                                "gva_share_pct": 0.9090909090909091,
                                "hours_flag": "",
                                "hours_presence": "observed",
                                "hours_thousand": 31.200000000000003,
                                "level": "a64",
                                "nominal_flag": "",
                                "nominal_gva_million_eur": 1.0,
                                "nominal_presence": "observed",
                                "partition_member": True,
                                "productivity_yoy_pct": None,
                                "real_flag": "",
                                "real_gva_clv2020_million_eur": None,
                                "real_gva_per_hour_eur": None,
                                "real_gva_yoy_pct": None,
                                "real_presence": "explicit_null",
                                "sector": "B",
                                "total_nominal_gva_million_eur": 110.0,
                                "vintage_sha256": (
                                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f9988"
                                    "62771d55"
                                ),
                                "year": 2025,
                            },
                            {
                                "geo": "PT",
                                "gva_share_pct": 14.0,
                                "hours_flag": "",
                                "hours_presence": "observed",
                                "hours_thousand": 420.0,
                                "level": "a64",
                                "nominal_flag": "",
                                "nominal_gva_million_eur": 14.0,
                                "nominal_presence": "observed",
                                "partition_member": True,
                                "productivity_yoy_pct": None,
                                "real_flag": "",
                                "real_gva_clv2020_million_eur": 13.299999999999999,
                                "real_gva_per_hour_eur": 31.66666666666666,
                                "real_gva_yoy_pct": None,
                                "real_presence": "observed",
                                "sector": "C",
                                "total_nominal_gva_million_eur": 100.0,
                                "vintage_sha256": (
                                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f9988"
                                    "62771d55"
                                ),
                                "year": 2024,
                            },
                        ],
                        "table": "eurostat_sector_year",
                        "total": 48,
                        "vintage": (
                            "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b"
                        ),
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/eurostat_concentration_year",
                    {
                        "offset": 9,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    200,
                    {
                        "limit": 100,
                        "offset": 9,
                        "rows": [
                            {
                                "complete_partition": False,
                                "effective_sectors": None,
                                "expected_sectors": 20,
                                "geo": "PT",
                                "hhi": None,
                                "level": "a64",
                                "observed_sector_sum": 100.0,
                                "observed_sectors": 20,
                                "partition_rows": 20,
                                "reported_total_gva": 110.0,
                                "residual_pct_total": 9.090909090909092,
                                "vintage_sha256": (
                                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f9988"
                                    "62771d55"
                                ),
                                "year": 2025,
                            },
                        ],
                        "table": "eurostat_concentration_year",
                        "total": 10,
                        "vintage": (
                            "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b"
                        ),
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_wealth_year",
                    {
                        "limit": 1,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    200,
                    {
                        "limit": 1,
                        "offset": 0,
                        "rows": [
                            {
                                "bulgaria_1996_baseline_flag": False,
                                "country_iso3": "AUT",
                                "foreign_assets_pc": None,
                                "foreign_liabilities_pc": None,
                                "human_capital_pc": None,
                                "indicators_absent": 7,
                                "indicators_explicit_null": 0,
                                "indicators_observed": 0,
                                "nonrenewable_natural_capital_pc": None,
                                "produced_capital_pc": None,
                                "real_gdp_per_capita_2015_usd": None,
                                "real_gdp_per_capita_yoy_pct": None,
                                "real_wealth_pc_chained_2019_usd": None,
                                "real_wealth_per_capita_yoy_pct": None,
                                "renewable_natural_capital_pc": None,
                                "vintage_sha256": (
                                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f9988"
                                    "62771d55"
                                ),
                                "wealth_presence": "absent",
                                "wealth_unit": "real_chained_2019_usd_per_capita",
                                "year": 1995,
                            },
                        ],
                        "table": "country_wealth_year",
                        "total": 858,
                        "vintage": (
                            "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b"
                        ),
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {},
                    422,
                    {
                        "detail": [
                            {
                                "input": None,
                                "loc": [
                                    "query",
                                    "vintage_sha256",
                                ],
                                "type": "missing",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/invalid",
                    {
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "invalid",
                                "loc": [
                                    "path",
                                    "table",
                                ],
                                "type": "literal_error",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "vintage_sha256": (
                            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": (
                                    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                                    "AAAAAAAA"
                                ),
                                "loc": [
                                    "query",
                                    "vintage_sha256",
                                ],
                                "type": "string_pattern_mismatch",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "limit": 0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "0",
                                "loc": [
                                    "query",
                                    "limit",
                                ],
                                "type": "greater_than_equal",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "limit": 101,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "101",
                                "loc": [
                                    "query",
                                    "limit",
                                ],
                                "type": "less_than_equal",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "offset": -1,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "-1",
                                "loc": [
                                    "query",
                                    "offset",
                                ],
                                "type": "greater_than_equal",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "offset": 100001,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "100001",
                                "loc": [
                                    "query",
                                    "offset",
                                ],
                                "type": "less_than_equal",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "start_year": 1994,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "1994",
                                "loc": [
                                    "query",
                                    "start_year",
                                ],
                                "type": "greater_than_equal",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "end_year": "latest",
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": [
                            {
                                "input": "latest",
                                "loc": [
                                    "query",
                                    "end_year",
                                ],
                                "type": "int_parsing",
                            },
                        ],
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "geo": "PT",
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": "Invalid filter for this table: geo",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "country_iso3": "prt",
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": "Invalid filter for this table: country_iso3",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "end_year": 2019,
                        "start_year": 2020,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    422,
                    {
                        "detail": "Start year must not exceed end year.",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "vintage_sha256": (
                            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                        ),
                    },
                    404,
                    {
                        "detail": "Requested GDP vintage is unavailable.",
                    },
                ],
                [
                    "POST",
                    "/v1/gdp-resilience/vintages",
                    {},
                    405,
                    {
                        "detail": "Method Not Allowed",
                    },
                ],
                [
                    "DELETE",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    405,
                    {
                        "detail": "Method Not Allowed",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/unknown",
                    {},
                    404,
                    {
                        "detail": "Not Found",
                    },
                ],
            ],
        },
        "refused": {
            "log": "2 4ffc556d8cc733853494d39b039a3652b1e4e2f870e41f1fa061caa213d6e27d",
            "responses": [
                [
                    "GET",
                    "/v1/gdp-resilience/vintages",
                    {},
                    503,
                    {
                        "detail": "Accepted GDP data is unavailable or invalid.",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "country_iso3": "PRT",
                        "limit": 1,
                        "start_year": 2023,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    503,
                    {
                        "detail": "Accepted GDP data is unavailable or invalid.",
                    },
                ],
            ],
        },
        "row_changed": {
            "log": "92 3d293b2e35aceee3e1e47ec390283690e750166a73fa0fc94bf326432adbdcaf",
            "responses": [
                [
                    "GET",
                    "/v1/gdp-resilience/vintages",
                    {},
                    503,
                    {
                        "detail": "Accepted GDP data is unavailable or invalid.",
                    },
                ],
                [
                    "GET",
                    "/v1/gdp-resilience/tables/country_economy_year",
                    {
                        "country_iso3": "PRT",
                        "limit": 1,
                        "start_year": 2023,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                    },
                    503,
                    {
                        "detail": "Accepted GDP data is unavailable or invalid.",
                    },
                ],
            ],
        },
    },
    "constants": {
        "deploy": [
            {
                "eurostat-services-energy-time": 7,
                "eurostat-services-relative-prices": 5,
                "world-bank-cwon-2024-gdp-resilience-2026-11-26": 16,
                "world-bank-wdi-gdp-resilience-2026-11-26": 25,
            },
            8518600,
            "research/raw",
            "https://[0-9a-f]{32}(?:\\.(?:eu|us))?\\.r2\\.cloudflarestorage\\.com",
        ],
        "postgres": [
            "dpl_gdp_v1",
            "dpl_curated_writer",
            "dpl_curated_reader",
            62600913001,
            "[0-9a-f]{64}",
            {
                "BIGINT": "bigint",
                "BOOLEAN": "boolean",
                "DOUBLE": "double precision",
                "INTEGER": "integer",
                "VARCHAR": "text",
            },
        ],
        "reader_api": [
            "country_economy_year",
            "country_wealth_year",
            "eurostat_sector_year",
            "eurostat_concentration_year",
        ],
        "tables": [
            [
                "country_economy_year",
                [
                    "country_iso3:VARCHAR",
                    "year:INTEGER",
                    "nominal_gdp_usd:DOUBLE",
                    "gdp_ppp_intl_dollars:DOUBLE",
                    "real_gdp_2015_usd:DOUBLE",
                    "population:DOUBLE",
                    "agriculture_pct_gdp:DOUBLE",
                    "industry_pct_gdp:DOUBLE",
                    "manufacturing_pct_gdp:DOUBLE",
                    "services_pct_gdp:DOUBLE",
                    "indicators_observed:BIGINT",
                    "indicators_explicit_null:BIGINT",
                    "indicators_absent:BIGINT",
                    "real_gdp_presence:VARCHAR",
                    "population_presence:VARCHAR",
                    "nominal_gdp_per_capita_usd:DOUBLE",
                    "gdp_ppp_per_capita_intl_dollars:DOUBLE",
                    "real_gdp_per_capita_2015_usd:DOUBLE",
                    "nonmanufacturing_industry_pct_gdp:DOUBLE",
                    "sector_sum_pct_gdp:DOUBLE",
                    "unallocated_pct_gdp:DOUBLE",
                    "hhi_three_broad_sectors:DOUBLE",
                    "hhi_four_sectors:DOUBLE",
                    "effective_three_sectors:DOUBLE",
                    "effective_four_sectors:DOUBLE",
                    "real_gdp_yoy_pct:DOUBLE",
                    "real_gdp_per_capita_yoy_pct:DOUBLE",
                    "vintage_sha256:VARCHAR",
                ],
                [
                    "country_iso3",
                    "year",
                ],
                1023,
                [
                    "vintage_sha256",
                    "country_iso3",
                    "year",
                ],
            ],
            [
                "country_wealth_year",
                [
                    "country_iso3:VARCHAR",
                    "year:INTEGER",
                    "real_wealth_pc_chained_2019_usd:DOUBLE",
                    "produced_capital_pc:DOUBLE",
                    "human_capital_pc:DOUBLE",
                    "renewable_natural_capital_pc:DOUBLE",
                    "nonrenewable_natural_capital_pc:DOUBLE",
                    "foreign_assets_pc:DOUBLE",
                    "foreign_liabilities_pc:DOUBLE",
                    "wealth_presence:VARCHAR",
                    "indicators_observed:BIGINT",
                    "indicators_explicit_null:BIGINT",
                    "indicators_absent:BIGINT",
                    "wealth_unit:VARCHAR",
                    "real_gdp_per_capita_2015_usd:DOUBLE",
                    "real_gdp_per_capita_yoy_pct:DOUBLE",
                    "real_wealth_per_capita_yoy_pct:DOUBLE",
                    "bulgaria_1996_baseline_flag:BOOLEAN",
                    "vintage_sha256:VARCHAR",
                ],
                [
                    "country_iso3",
                    "year",
                ],
                858,
                [
                    "vintage_sha256",
                    "country_iso3",
                    "year",
                ],
            ],
            [
                "eurostat_sector_year",
                [
                    "level:VARCHAR",
                    "geo:VARCHAR",
                    "year:INTEGER",
                    "sector:VARCHAR",
                    "nominal_gva_million_eur:DOUBLE",
                    "real_gva_clv2020_million_eur:DOUBLE",
                    "nominal_presence:VARCHAR",
                    "real_presence:VARCHAR",
                    "nominal_flag:VARCHAR",
                    "real_flag:VARCHAR",
                    "total_nominal_gva_million_eur:DOUBLE",
                    "partition_member:BOOLEAN",
                    "hours_thousand:DOUBLE",
                    "hours_presence:VARCHAR",
                    "hours_flag:VARCHAR",
                    "gva_share_pct:DOUBLE",
                    "real_gva_per_hour_eur:DOUBLE",
                    "real_gva_yoy_pct:DOUBLE",
                    "productivity_yoy_pct:DOUBLE",
                    "vintage_sha256:VARCHAR",
                ],
                [
                    "level",
                    "geo",
                    "sector",
                    "year",
                ],
                31248,
                [
                    "vintage_sha256",
                    "level",
                    "geo",
                    "sector",
                    "year",
                ],
            ],
            [
                "eurostat_concentration_year",
                [
                    "level:VARCHAR",
                    "geo:VARCHAR",
                    "year:INTEGER",
                    "expected_sectors:INTEGER",
                    "partition_rows:BIGINT",
                    "observed_sectors:BIGINT",
                    "reported_total_gva:DOUBLE",
                    "observed_sector_sum:DOUBLE",
                    "residual_pct_total:DOUBLE",
                    "complete_partition:BOOLEAN",
                    "hhi:DOUBLE",
                    "effective_sectors:DOUBLE",
                    "vintage_sha256:VARCHAR",
                ],
                [
                    "level",
                    "geo",
                    "year",
                ],
                1736,
                [
                    "vintage_sha256",
                    "level",
                    "geo",
                    "year",
                ],
            ],
        ],
    },
    "contract": {
        "checked": [
            [
                "EU27_2020",
                2021,
                -0.0,
                True,
                None,
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ],
            [
                "PT",
                2021,
                0.0,
                None,
                3,
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ],
        ],
        "content_sha256": [
            "89d1a8a3fc262ea44c7ae8ac2756191d509a1da8dd3b39d8d099397308ffa842",
            "82af1a5761a118fd0cca92531585d2fbd88ba5bdc3f90f7f9eb61ec5a36b5c38",
            "82af1a5761a118fd0cca92531585d2fbd88ba5bdc3f90f7f9eb61ec5a36b5c38",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ],
        "digest": [
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "b6aba40a7ba89b259df1c4f3f0830e9eff138c872ab1d64a86fee26911afc133",
        ],
        "hash": [
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "PublicationError: Expected an exact SHA-256.",
            "PublicationError: Expected an exact SHA-256.",
            "PublicationError: Expected an exact SHA-256.",
            "PublicationError: Expected an exact SHA-256.",
            "PublicationError: Expected an exact SHA-256.",
        ],
        "json": '{"a":"\\u00e9","b":[1.5,null,true,-0.0]}',
        "refusals": [
            "PublicationError: Unexpected row count: example_year",
            "PublicationError: Unexpected row count: example_year",
            "PublicationError: Null or duplicate Gold natural key.",
            "PublicationError: Row width or vintage mismatch.",
            "PublicationError: Row width or vintage mismatch.",
            "PublicationError: Unexpected relational scalar type.",
            "PublicationError: Unexpected relational scalar type.",
            "PublicationError: Unexpected relational scalar type.",
            "PublicationError: Unexpected relational scalar type.",
            "PublicationError: Nonfinite Gold measure.",
            "PublicationError: Nonfinite Gold measure.",
            "PublicationError: Text contains an invalid PostgreSQL character.",
            "PublicationError: Null or duplicate Gold natural key.",
            "PublicationError: Null or duplicate Gold natural key.",
        ],
        "schema_sha256": "f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c483c07fa",
        "spec": [
            [
                "geo",
                "year",
                "value",
                "flag",
                "cells",
                "vintage_sha256",
            ],
            [
                "vintage_sha256",
                "geo",
                "year",
            ],
        ],
        "statements": [
            "CREATE SCHEMA dpl_gdp_v1",
            (
                "CREATE TABLE dpl_gdp_v1.schema_contract (version integer "
                "PRIMARY KEY, sha256 text NOT NULL)"
            ),
            (
                "CREATE TABLE dpl_gdp_v1.vintages (vintage_sha256 text PRIMARY "
                "KEY, identity jsonb NOT NULL, gold_receipt_sha256 text NOT "
                "NULL, accepted_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            ),
            (
                "CREATE TABLE dpl_gdp_v1.country_economy_year (country_iso3 text "
                "NOT NULL, year integer NOT NULL, nominal_gdp_usd double "
                "precision, gdp_ppp_intl_dollars double precision, "
                "real_gdp_2015_usd double precision, population double "
                "precision, agriculture_pct_gdp double precision, "
                "industry_pct_gdp double precision, manufacturing_pct_gdp double "
                "precision, services_pct_gdp double precision, "
                "indicators_observed bigint, indicators_explicit_null bigint, "
                "indicators_absent bigint, real_gdp_presence text, "
                "population_presence text, nominal_gdp_per_capita_usd double "
                "precision, gdp_ppp_per_capita_intl_dollars double precision, "
                "real_gdp_per_capita_2015_usd double precision, "
                "nonmanufacturing_industry_pct_gdp double precision, "
                "sector_sum_pct_gdp double precision, unallocated_pct_gdp double "
                "precision, hhi_three_broad_sectors double precision, "
                "hhi_four_sectors double precision, effective_three_sectors "
                "double precision, effective_four_sectors double precision, "
                "real_gdp_yoy_pct double precision, real_gdp_per_capita_yoy_pct "
                "double precision, vintage_sha256 text NOT NULL, PRIMARY KEY "
                "(vintage_sha256, country_iso3, year), FOREIGN KEY "
                "(vintage_sha256) REFERENCES dpl_gdp_v1.vintages(vintage_sha256))"
            ),
            (
                "CREATE TABLE dpl_gdp_v1.country_wealth_year (country_iso3 text "
                "NOT NULL, year integer NOT NULL, "
                "real_wealth_pc_chained_2019_usd double precision, "
                "produced_capital_pc double precision, human_capital_pc double "
                "precision, renewable_natural_capital_pc double precision, "
                "nonrenewable_natural_capital_pc double precision, "
                "foreign_assets_pc double precision, foreign_liabilities_pc "
                "double precision, wealth_presence text, indicators_observed "
                "bigint, indicators_explicit_null bigint, indicators_absent "
                "bigint, wealth_unit text, real_gdp_per_capita_2015_usd double "
                "precision, real_gdp_per_capita_yoy_pct double precision, "
                "real_wealth_per_capita_yoy_pct double precision, "
                "bulgaria_1996_baseline_flag boolean, vintage_sha256 text NOT "
                "NULL, PRIMARY KEY (vintage_sha256, country_iso3, year), FOREIGN "
                "KEY (vintage_sha256) REFERENCES dpl_gdp_v1.vintages(vintage_sha256))"
            ),
            (
                "CREATE TABLE dpl_gdp_v1.eurostat_sector_year (level text NOT "
                "NULL, geo text NOT NULL, year integer NOT NULL, sector text NOT "
                "NULL, nominal_gva_million_eur double precision, "
                "real_gva_clv2020_million_eur double precision, nominal_presence "
                "text, real_presence text, nominal_flag text, real_flag text, "
                "total_nominal_gva_million_eur double precision, "
                "partition_member boolean, hours_thousand double precision, "
                "hours_presence text, hours_flag text, gva_share_pct double "
                "precision, real_gva_per_hour_eur double precision, "
                "real_gva_yoy_pct double precision, productivity_yoy_pct double "
                "precision, vintage_sha256 text NOT NULL, PRIMARY KEY "
                "(vintage_sha256, level, geo, sector, year), FOREIGN KEY "
                "(vintage_sha256) REFERENCES dpl_gdp_v1.vintages(vintage_sha256))"
            ),
            (
                "CREATE TABLE dpl_gdp_v1.eurostat_concentration_year (level text "
                "NOT NULL, geo text NOT NULL, year integer NOT NULL, "
                "expected_sectors integer, partition_rows bigint, "
                "observed_sectors bigint, reported_total_gva double precision, "
                "observed_sector_sum double precision, residual_pct_total double "
                "precision, complete_partition boolean, hhi double precision, "
                "effective_sectors double precision, vintage_sha256 text NOT "
                "NULL, PRIMARY KEY (vintage_sha256, level, geo, year), FOREIGN "
                "KEY (vintage_sha256) REFERENCES dpl_gdp_v1.vintages(vintage_sha256))"
            ),
            "REVOKE ALL ON SCHEMA dpl_gdp_v1 FROM PUBLIC",
            "GRANT USAGE ON SCHEMA dpl_gdp_v1 TO dpl_curated_reader, dpl_curated_writer",
            (
                "GRANT SELECT ON ALL TABLES IN SCHEMA dpl_gdp_v1 TO "
                "dpl_curated_reader, dpl_curated_writer"
            ),
            (
                "GRANT INSERT ON dpl_gdp_v1.vintages, "
                "dpl_gdp_v1.country_economy_year, "
                "dpl_gdp_v1.country_wealth_year, "
                "dpl_gdp_v1.eurostat_sector_year, "
                "dpl_gdp_v1.eurostat_concentration_year TO dpl_curated_writer"
            ),
        ],
    },
    "database": {
        "drifts": {
            "accepted_at": [
                {
                    "log": "40 b08ddf3c595c619aef91b7112e28d679f6640da3d5f8ce239fb5746b24958141",
                    "result": "7055a9499d9c652db5431032bfaafed2f7f622a04ec8d4f13b0ad90bc84832ed",
                },
                {
                    "log": "39 a3302bfd51f942fa1de26067a3a421cff9361c992034e57687b58d9642557d21",
                    "result": "ef595daa8d139adc0004bc44db3db800261b16528fbfe7feaf75286571bdcfa2",
                },
            ],
            "column_type": [
                {
                    "log": "16 8df71322b34a66ef5e1f27be1c2a2139b26cbdcc6cf78e936bc226ae41c03ea1",
                    "result": "PublicationError: Incompatible GDP relation: country_economy_year",
                },
                {
                    "log": "15 76f70d86f720526b61ea55747227ca9bf41ed8e99adc8d52818d883e97dfe17f",
                    "result": "PublicationError: Incompatible GDP relation: country_economy_year",
                },
            ],
            "contract": [
                {
                    "log": "7 491f598019e4935300ff9d20838356bce4d641f4bb6363ebf4137a1e747586db",
                    "result": "PublicationError: Unknown or edited GDP schema contract.",
                },
                {
                    "log": "6 0bfbb5231e64e81eed5202217357477b0ade2f913391499ea00ba992ffddeffd",
                    "result": "PublicationError: Unknown or edited GDP schema contract.",
                },
            ],
            "foreign_key": [
                {
                    "log": "20 24a0d8ffb4d8b3359a78f77bf3cfd461688dd10545ac68b1d1169e01b14a450c",
                    "result": "PublicationError: GDP vintage foreign key missing.",
                },
                {
                    "log": "19 ca024b85e641ee939eb1c32be57fa3e713228bfb3f468119e4cf0ac4b9660d9f",
                    "result": "PublicationError: GDP vintage foreign key missing.",
                },
            ],
            "ledger": [
                {
                    "log": "36 518449de5bc32cb24c81b6167a2a3c18c5d78c3be7116a7ddf9742cfb1508de7",
                    "result": (
                        "PublicationError: Existing accepted vintage identity differs; "
                        "refusing repair."
                    ),
                },
                {
                    "log": "35 7f40da062e7357e0c7734aefbf45e6def68145838e76b2d5a970c96c7ebf564c",
                    "result": (
                        "PublicationError: Existing accepted vintage identity differs; "
                        "refusing repair."
                    ),
                },
            ],
            "primary_key": [
                {
                    "log": "17 ce5aadacc70dbb637afa0afb2038949afc0511e4a25fed1fbe7f202054242ba4",
                    "result": "PublicationError: Incompatible GDP relation: country_economy_year",
                },
                {
                    "log": "16 3e414c777ebd724f479b7708e130c0c80a78e590163ffe51540ded13b88fa76f",
                    "result": "PublicationError: Incompatible GDP relation: country_economy_year",
                },
            ],
            "reader_login_insert": [
                {
                    "log": "40 b08ddf3c595c619aef91b7112e28d679f6640da3d5f8ce239fb5746b24958141",
                    "result": "7055a9499d9c652db5431032bfaafed2f7f622a04ec8d4f13b0ad90bc84832ed",
                },
                {
                    "log": "39 a3302bfd51f942fa1de26067a3a421cff9361c992034e57687b58d9642557d21",
                    "result": "ef595daa8d139adc0004bc44db3db800261b16528fbfe7feaf75286571bdcfa2",
                },
            ],
            "reader_select": [
                {
                    "log": "19 effbe6352e75dbaf03f4a3d2dc905461ce8ad147d9900b94521f959e371fce90",
                    "result": "PublicationError: GDP reader/writer privilege contract differs.",
                },
                {
                    "log": "18 a182949a1dbb040469807f86af3ac3cb29bcaf2358211ad2594180014ea3b68b",
                    "result": "PublicationError: GDP reader/writer privilege contract differs.",
                },
            ],
            "row_added": [
                {
                    "log": "37 551c79049ab8a54ba82e1baeacab24183c012b3409fe6b3df431299032e05912",
                    "result": "PublicationError: Unexpected row count: country_economy_year",
                },
                {
                    "log": "36 081f2e209d0c31df5867ed8ecc232822058c3fcd7d637524e948bc088746d852",
                    "result": "PublicationError: Unexpected row count: country_economy_year",
                },
            ],
            "row_changed": [
                {
                    "log": "37 551c79049ab8a54ba82e1baeacab24183c012b3409fe6b3df431299032e05912",
                    "result": (
                        "PublicationError: PostgreSQL read-back differs: country_economy_year"
                    ),
                },
                {
                    "log": "36 081f2e209d0c31df5867ed8ecc232822058c3fcd7d637524e948bc088746d852",
                    "result": (
                        "PublicationError: PostgreSQL read-back differs: country_economy_year"
                    ),
                },
            ],
            "row_removed": [
                {
                    "log": "37 551c79049ab8a54ba82e1baeacab24183c012b3409fe6b3df431299032e05912",
                    "result": "PublicationError: Unexpected row count: country_economy_year",
                },
                {
                    "log": "36 081f2e209d0c31df5867ed8ecc232822058c3fcd7d637524e948bc088746d852",
                    "result": "PublicationError: Unexpected row count: country_economy_year",
                },
            ],
            "trigger": [
                {
                    "log": "18 34bc9235ac06fa8d2ef5452773989064f80a46fd3c82dd664d654d7e569e8bd6",
                    "result": "PublicationError: Unexpected GDP table trigger.",
                },
                {
                    "log": "17 bd69f0fc677109b68adeb8ff5ee62051fd9810cdfbee02cb210f27c12386c521",
                    "result": "PublicationError: Unexpected GDP table trigger.",
                },
            ],
            "writer_login_update": [
                {
                    "log": "40 b08ddf3c595c619aef91b7112e28d679f6640da3d5f8ce239fb5746b24958141",
                    "result": "7055a9499d9c652db5431032bfaafed2f7f622a04ec8d4f13b0ad90bc84832ed",
                },
                {
                    "log": "39 a3302bfd51f942fa1de26067a3a421cff9361c992034e57687b58d9642557d21",
                    "result": "ef595daa8d139adc0004bc44db3db800261b16528fbfe7feaf75286571bdcfa2",
                },
            ],
            "writer_update": [
                {
                    "log": "19 effbe6352e75dbaf03f4a3d2dc905461ce8ad147d9900b94521f959e371fce90",
                    "result": "PublicationError: GDP reader/writer privilege contract differs.",
                },
                {
                    "log": "18 a182949a1dbb040469807f86af3ac3cb29bcaf2358211ad2594180014ea3b68b",
                    "result": "PublicationError: GDP reader/writer privilege contract differs.",
                },
            ],
        },
        "initialize": [
            {
                "log": "8 8568c985583cfc4aa66a9bbb391c4ced41ac14bb7e2b283872e84ebc37a6ac86",
                "result": "_DatabaseError: permission denied: CREATE",
            },
            {
                "log": "48 b33b1037b729fd70fe73cd349128fea4af5e290a0d710a7b3ac375111da5a35e",
                "result": {
                    "created": True,
                    "operation": "initialize_schema",
                    "schema": "dpl_gdp_v1",
                },
            },
            {
                "log": "36 fb31edd2a47b5265e781563c1eca4f4a43d1ae344910c458129fb8733d6adfae",
                "result": {
                    "created": False,
                    "operation": "initialize_schema",
                    "schema": "dpl_gdp_v1",
                },
            },
            {
                "log": "36 72f7cfb302ce627c5e193733789b8ef3d147ad7a75973a6b106a8de1aa9a8a52",
                "result": {
                    "created": False,
                    "operation": "initialize_schema",
                    "schema": "dpl_gdp_v1",
                },
            },
        ],
        "initialize_edited": [
            {
                "log": "8 f837bc7075787e6ddc4a262522ba0a8f1f7a9ab6989b65e70a1795a88bd91417",
                "result": "PublicationError: Unknown or edited GDP schema contract.",
            },
            {
                "columns": [
                    "version integer NOT NULL",
                    "sha256 text NOT NULL",
                ],
                "defaults": {},
                "foreign": [],
                "grants": {
                    "dpl_curated_reader": [
                        "SELECT",
                    ],
                    "dpl_curated_writer": [
                        "SELECT",
                    ],
                },
                "key": [
                    "version",
                ],
                "rows": 1,
                "sha256": "724d75977b3dc9d12dc79b9904ee16da7b8a1bd9ac112c3a37f5d97221bcd5de",
            },
        ],
        "initialized": {
            "schemas": [
                "dpl_gdp_v1",
            ],
            "tables": {
                "dpl_gdp_v1.country_economy_year": {
                    "columns": [
                        "country_iso3 text NOT NULL",
                        "year integer NOT NULL",
                        "nominal_gdp_usd double precision",
                        "gdp_ppp_intl_dollars double precision",
                        "real_gdp_2015_usd double precision",
                        "population double precision",
                        "agriculture_pct_gdp double precision",
                        "industry_pct_gdp double precision",
                        "manufacturing_pct_gdp double precision",
                        "services_pct_gdp double precision",
                        "indicators_observed bigint",
                        "indicators_explicit_null bigint",
                        "indicators_absent bigint",
                        "real_gdp_presence text",
                        "population_presence text",
                        "nominal_gdp_per_capita_usd double precision",
                        "gdp_ppp_per_capita_intl_dollars double precision",
                        "real_gdp_per_capita_2015_usd double precision",
                        "nonmanufacturing_industry_pct_gdp double precision",
                        "sector_sum_pct_gdp double precision",
                        "unallocated_pct_gdp double precision",
                        "hhi_three_broad_sectors double precision",
                        "hhi_four_sectors double precision",
                        "effective_three_sectors double precision",
                        "effective_four_sectors double precision",
                        "real_gdp_yoy_pct double precision",
                        "real_gdp_per_capita_yoy_pct double precision",
                        "vintage_sha256 text NOT NULL",
                    ],
                    "defaults": {},
                    "foreign": [
                        [
                            "vintage_sha256",
                            "dpl_gdp_v1.vintages",
                            "vintage_sha256",
                        ],
                    ],
                    "grants": {
                        "dpl_curated_reader": [
                            "SELECT",
                        ],
                        "dpl_curated_writer": [
                            "INSERT",
                            "SELECT",
                        ],
                    },
                    "key": [
                        "vintage_sha256",
                        "country_iso3",
                        "year",
                    ],
                    "rows": 0,
                    "sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                },
                "dpl_gdp_v1.country_wealth_year": {
                    "columns": [
                        "country_iso3 text NOT NULL",
                        "year integer NOT NULL",
                        "real_wealth_pc_chained_2019_usd double precision",
                        "produced_capital_pc double precision",
                        "human_capital_pc double precision",
                        "renewable_natural_capital_pc double precision",
                        "nonrenewable_natural_capital_pc double precision",
                        "foreign_assets_pc double precision",
                        "foreign_liabilities_pc double precision",
                        "wealth_presence text",
                        "indicators_observed bigint",
                        "indicators_explicit_null bigint",
                        "indicators_absent bigint",
                        "wealth_unit text",
                        "real_gdp_per_capita_2015_usd double precision",
                        "real_gdp_per_capita_yoy_pct double precision",
                        "real_wealth_per_capita_yoy_pct double precision",
                        "bulgaria_1996_baseline_flag boolean",
                        "vintage_sha256 text NOT NULL",
                    ],
                    "defaults": {},
                    "foreign": [
                        [
                            "vintage_sha256",
                            "dpl_gdp_v1.vintages",
                            "vintage_sha256",
                        ],
                    ],
                    "grants": {
                        "dpl_curated_reader": [
                            "SELECT",
                        ],
                        "dpl_curated_writer": [
                            "INSERT",
                            "SELECT",
                        ],
                    },
                    "key": [
                        "vintage_sha256",
                        "country_iso3",
                        "year",
                    ],
                    "rows": 0,
                    "sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                },
                "dpl_gdp_v1.eurostat_concentration_year": {
                    "columns": [
                        "level text NOT NULL",
                        "geo text NOT NULL",
                        "year integer NOT NULL",
                        "expected_sectors integer",
                        "partition_rows bigint",
                        "observed_sectors bigint",
                        "reported_total_gva double precision",
                        "observed_sector_sum double precision",
                        "residual_pct_total double precision",
                        "complete_partition boolean",
                        "hhi double precision",
                        "effective_sectors double precision",
                        "vintage_sha256 text NOT NULL",
                    ],
                    "defaults": {},
                    "foreign": [
                        [
                            "vintage_sha256",
                            "dpl_gdp_v1.vintages",
                            "vintage_sha256",
                        ],
                    ],
                    "grants": {
                        "dpl_curated_reader": [
                            "SELECT",
                        ],
                        "dpl_curated_writer": [
                            "INSERT",
                            "SELECT",
                        ],
                    },
                    "key": [
                        "vintage_sha256",
                        "level",
                        "geo",
                        "year",
                    ],
                    "rows": 0,
                    "sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                },
                "dpl_gdp_v1.eurostat_sector_year": {
                    "columns": [
                        "level text NOT NULL",
                        "geo text NOT NULL",
                        "year integer NOT NULL",
                        "sector text NOT NULL",
                        "nominal_gva_million_eur double precision",
                        "real_gva_clv2020_million_eur double precision",
                        "nominal_presence text",
                        "real_presence text",
                        "nominal_flag text",
                        "real_flag text",
                        "total_nominal_gva_million_eur double precision",
                        "partition_member boolean",
                        "hours_thousand double precision",
                        "hours_presence text",
                        "hours_flag text",
                        "gva_share_pct double precision",
                        "real_gva_per_hour_eur double precision",
                        "real_gva_yoy_pct double precision",
                        "productivity_yoy_pct double precision",
                        "vintage_sha256 text NOT NULL",
                    ],
                    "defaults": {},
                    "foreign": [
                        [
                            "vintage_sha256",
                            "dpl_gdp_v1.vintages",
                            "vintage_sha256",
                        ],
                    ],
                    "grants": {
                        "dpl_curated_reader": [
                            "SELECT",
                        ],
                        "dpl_curated_writer": [
                            "INSERT",
                            "SELECT",
                        ],
                    },
                    "key": [
                        "vintage_sha256",
                        "level",
                        "geo",
                        "sector",
                        "year",
                    ],
                    "rows": 0,
                    "sha256": "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                },
                "dpl_gdp_v1.schema_contract": {
                    "columns": [
                        "version integer NOT NULL",
                        "sha256 text NOT NULL",
                    ],
                    "defaults": {},
                    "foreign": [],
                    "grants": {
                        "dpl_curated_reader": [
                            "SELECT",
                        ],
                        "dpl_curated_writer": [
                            "SELECT",
                        ],
                    },
                    "key": [
                        "version",
                    ],
                    "rows": 1,
                    "sha256": "c419de3fa44e1beb37956dd162c5b49ea2ffde00bd8bd9883867a9b48f3df3fe",
                },
                "dpl_gdp_v1.vintages": {
                    "columns": [
                        "vintage_sha256 text NOT NULL",
                        "identity jsonb NOT NULL",
                        "gold_receipt_sha256 text NOT NULL",
                        "accepted_at timestamp with time zone NOT NULL",
                    ],
                    "defaults": {
                        "accepted_at": "CURRENT_TIMESTAMP",
                    },
                    "foreign": [],
                    "grants": {
                        "dpl_curated_reader": [
                            "SELECT",
                        ],
                        "dpl_curated_writer": [
                            "INSERT",
                            "SELECT",
                        ],
                    },
                    "key": [
                        "vintage_sha256",
                    ],
                    "rows": 0,
                    "sha256": None,
                },
            },
        },
        "ledger": [
            {
                "accepted_at": "2026-12-07T12:00:02+00:00",
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "identity": "2ed99659b49cf5f680cf3750f22e66c4266db413bdbbdf3099247daf141569dd",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        ],
        "production_ledger": [
            {
                "accepted_at": "2026-12-07T12:00:02+00:00",
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "identity": "5384b3c75f8ffcf534f3d3df80cf688c6a1631fe6612e30fb866f20d84b533a1",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        ],
        "publish": [
            {
                "log": "35 7f40da062e7357e0c7734aefbf45e6def68145838e76b2d5a970c96c7ebf564c",
                "result": "PublicationError: Requested vintage is not accepted.",
            },
            {
                "log": "37 48ccf7c35cf4f8516b21961eadbbb6361242cc4b85cdb7ff067fc0c3ca5497c6",
                "result": "_DatabaseError: permission denied: INSERT",
            },
            {
                "log": "45 e6d50a94154b45e39c7260e49979c3f2fb555560037533f442257912bec66bbc",
                "result": {
                    "created": True,
                    "operation": "publish",
                    "status": "accepted",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            {
                "log": "40 b08ddf3c595c619aef91b7112e28d679f6640da3d5f8ce239fb5746b24958141",
                "result": {
                    "created": False,
                    "operation": "publish",
                    "status": "accepted",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            {
                "log": "39 a3302bfd51f942fa1de26067a3a421cff9361c992034e57687b58d9642557d21",
                "result": {
                    "created": False,
                    "operation": "verify",
                    "status": "verified",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            {
                "log": "39 9797901d13079aebc6693184444f24971cf503fb0667b5009a5264aa64cbbd3a",
                "result": {
                    "created": False,
                    "operation": "verify",
                    "status": "verified",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            {
                "log": "36 518449de5bc32cb24c81b6167a2a3c18c5d78c3be7116a7ddf9742cfb1508de7",
                "result": (
                    "PublicationError: Existing accepted vintage identity differs; refusing repair."
                ),
            },
        ],
        "published": {
            "dpl_gdp_v1.country_economy_year": [
                1023,
                "c90e26d67935ff505e6db59350c728d1ebf6e85346bbe02a6c75d31d33bfac2d",
            ],
            "dpl_gdp_v1.country_wealth_year": [
                858,
                "7275192240f34ef67ca9381dd36c9acff8373b06260c676623bd2d7e1466ae47",
            ],
            "dpl_gdp_v1.eurostat_concentration_year": [
                10,
                "f4b4fd106e232c7af64b9fef8db863bdd83f0021537dfb8b662ef0a832fb2193",
            ],
            "dpl_gdp_v1.eurostat_sector_year": [
                168,
                "10d4624e20da788a3be27fffd184806c0f18312319e37e8c17f7e69dececb89a",
            ],
            "dpl_gdp_v1.schema_contract": [
                1,
                "c419de3fa44e1beb37956dd162c5b49ea2ffde00bd8bd9883867a9b48f3df3fe",
            ],
            "dpl_gdp_v1.vintages": [
                1,
                None,
            ],
        },
        "refusals": {
            "autocommit": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": (
                    "PostgresServiceError: An idle connection with autocommit=False is required."
                ),
            },
            "busy": {
                "log": "6 f4d234062d9dbe95b73527d247f4547a6365d3519aa901f8df0526a95c857bf0",
                "result": "PublicationError: Another GDP publication operation is active.",
            },
            "busy_verify": {
                "log": "39 a3302bfd51f942fa1de26067a3a421cff9361c992034e57687b58d9642557d21",
                "result": {
                    "created": False,
                    "operation": "verify",
                    "status": "verified",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            "dev_target": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": (
                    "PublicationError: Select an explicit local or Neon development target label."
                ),
            },
            "inventory": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "PublicationError: Publication table inventory differs from plan.",
            },
            "no_schema": {
                "log": "7 491f598019e4935300ff9d20838356bce4d641f4bb6363ebf4137a1e747586db",
                "result": '_DatabaseError: relation "dpl_gdp_v1.schema_contract" does not exist',
            },
            "not_accepted": {
                "log": "35 7f40da062e7357e0c7734aefbf45e6def68145838e76b2d5a970c96c7ebf564c",
                "result": "PublicationError: Requested vintage is not accepted.",
            },
            "order": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "PublicationError: Publication table inventory differs from plan.",
            },
            "production": {
                "log": "45 7b2dc4d4463803ef321100f201c6edf31741de70cc04403f44289e17c7f095fd",
                "result": {
                    "created": True,
                    "operation": "publish",
                    "status": "accepted",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "neon-prod-gdp",
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            "production_target": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "PublicationError: Select the explicit production GDP target.",
            },
            "target": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": (
                    "PublicationError: Select an explicit local or Neon development target label."
                ),
            },
            "transaction": {
                "log": "1 28e7f1ffbdfd86a4043882da655fc49674c9ac357a1e1a627876dbfa66629d48",
                "result": (
                    "PostgresServiceError: An idle connection with autocommit=False is required."
                ),
            },
        },
    },
    "deploy": {
        "deploy_receipts": {
            "gdp_deploy_bronze_first_e0000000000000000000000000000001.json": {
                "datasets": [
                    {
                        "bytes_verified": 14556,
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "files_published": 0,
                        "files_reused": 25,
                        "manifest_sha256": (
                            "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000001.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000001",
                    },
                    {
                        "bytes_verified": 10617,
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "files_published": 0,
                        "files_reused": 16,
                        "manifest_sha256": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000002.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000002",
                    },
                    {
                        "bytes_verified": 5760,
                        "dataset_id": "eurostat-services-energy-time",
                        "files_published": 0,
                        "files_reused": 7,
                        "manifest_sha256": (
                            "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000003.json"
                        ),
                        "registry_commit": "2222222222222222222222222222222222222222",
                        "run_id": "b0000000000000000000000000000003",
                    },
                    {
                        "bytes_verified": 8487667,
                        "dataset_id": "eurostat-services-relative-prices",
                        "files_published": 0,
                        "files_reused": 5,
                        "manifest_sha256": (
                            "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000004.json"
                        ),
                        "registry_commit": "3333333333333333333333333333333333333333",
                        "run_id": "b0000000000000000000000000000004",
                    },
                ],
                "operation": "gdp_resilience_ingestion",
            },
            "gdp_deploy_bronze_replay_e0000000000000000000000000000002.json": {
                "datasets": [
                    {
                        "bytes_verified": 14556,
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "files_published": 0,
                        "files_reused": 25,
                        "manifest_sha256": (
                            "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000005.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000005",
                    },
                    {
                        "bytes_verified": 10617,
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "files_published": 0,
                        "files_reused": 16,
                        "manifest_sha256": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000006.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000006",
                    },
                    {
                        "bytes_verified": 5760,
                        "dataset_id": "eurostat-services-energy-time",
                        "files_published": 0,
                        "files_reused": 7,
                        "manifest_sha256": (
                            "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000007.json"
                        ),
                        "registry_commit": "2222222222222222222222222222222222222222",
                        "run_id": "b0000000000000000000000000000007",
                    },
                    {
                        "bytes_verified": 8487667,
                        "dataset_id": "eurostat-services-relative-prices",
                        "files_published": 0,
                        "files_reused": 5,
                        "manifest_sha256": (
                            "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                        ),
                        "receipt_path": (
                            "<scratch>/w/manifests/registry_handoff_ingestion_b00000000000000"
                            "00000000000000008.json"
                        ),
                        "registry_commit": "3333333333333333333333333333333333333333",
                        "run_id": "b0000000000000000000000000000008",
                    },
                ],
                "operation": "gdp_resilience_ingestion",
            },
            "gdp_deploy_prepared_e0000000000000000000000000000003.json": {
                "bronze_bytes": 8518600,
                "bronze_first": "gdp_deploy_bronze_first_e0000000000000000000000000000001.json",
                "bronze_objects": 53,
                "bronze_replay": "gdp_deploy_bronze_replay_e0000000000000000000000000000002.json",
                "created_at": "2026-12-07T12:00:00+00:00",
                "gold_receipt": "gdp_resilience_gold_d0000000000000000000000000000001.json",
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "handoffs": {
                    "eurostat-services-energy-time": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "eurostat-services-relative-prices": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "world-bank-wdi-gdp-resilience-2026-11-26": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                },
                "schema_version": 1,
                "silver_receipt": "gdp_resilience_silver_c0000000000000000000000000000001.json",
                "silver_receipt_sha256": (
                    "5db97bc989c4fad1c8179352d48424f2593914b445dcd13b0e18c0a41bf5a089"
                ),
                "source_inventory_sha256": (
                    "f2d63bdcc994d596c8f17136621c7c1688853e0f41f007a8f909a4f8014bb677"
                ),
                "status": "prepared",
                "storage": {
                    "backend": "local",
                    "object_root": "<scratch>/w/object-store",
                },
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "outputs": [
            [
                (
                    "silver/gdp-resilience/v1/eurostat-services-energy-time/222222222"
                    "2222222222222222222222222222222/64eec02c699691e278c59422f229854d"
                    "ee16fe4d85389925feac539013df6015/nama_10_a10.parquet"
                ),
                "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc",
            ],
            [
                (
                    "silver/gdp-resilience/v1/eurostat-services-energy-time/222222222"
                    "2222222222222222222222222222222/64eec02c699691e278c59422f229854d"
                    "ee16fe4d85389925feac539013df6015/nama_10_a10_e.parquet"
                ),
                "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6",
            ],
            [
                (
                    "silver/gdp-resilience/v1/eurostat-services-relative-prices/33333"
                    "33333333333333333333333333333333333/b46f04369f2ede837114155e12cf"
                    "a4e00ebfe6509becfde315dd8eda1617bdf2/nama_10_a64.parquet"
                ),
                "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e",
            ],
            [
                (
                    "silver/gdp-resilience/v1/eurostat-services-relative-prices/33333"
                    "33333333333333333333333333333333333/b46f04369f2ede837114155e12cf"
                    "a4e00ebfe6509becfde315dd8eda1617bdf2/nama_10_a64_e.parquet"
                ),
                "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7",
            ],
            [
                (
                    "silver/gdp-resilience/v1/world-bank-cwon-2024-gdp-resilience-202"
                    "6-11-26/1111111111111111111111111111111111111111/3007c97cc90560c"
                    "7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40/cwon_observati"
                    "ons.parquet"
                ),
                "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944",
            ],
            [
                (
                    "silver/gdp-resilience/v1/world-bank-wdi-gdp-resilience-2026-11-2"
                    "6/1111111111111111111111111111111111111111/b8519c59caeb30c7924ec"
                    "1a619fda81c70fb002a3d467bf0a09470fbf27f9b98/wdi_observations.parquet"
                ),
                "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8",
            ],
            [
                (
                    "gold/gdp-resilience/v1/84b5b274136c12678473144fcea4fa3131b75ac62"
                    "c34b11c3d8f998862771d55/country_economy_year.parquet"
                ),
                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a",
            ],
            [
                (
                    "gold/gdp-resilience/v1/84b5b274136c12678473144fcea4fa3131b75ac62"
                    "c34b11c3d8f998862771d55/country_wealth_year.parquet"
                ),
                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5",
            ],
            [
                (
                    "gold/gdp-resilience/v1/84b5b274136c12678473144fcea4fa3131b75ac62"
                    "c34b11c3d8f998862771d55/eurostat_concentration_year.parquet"
                ),
                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da",
            ],
            [
                (
                    "gold/gdp-resilience/v1/84b5b274136c12678473144fcea4fa3131b75ac62"
                    "c34b11c3d8f998862771d55/eurostat_sector_year.parquet"
                ),
                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69",
            ],
        ],
        "plan": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "bytes": 8518600,
                "handoffs": {
                    "eurostat-services-energy-time": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "eurostat-services-relative-prices": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "world-bank-wdi-gdp-resilience-2026-11-26": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                },
                "objects": 53,
                "operation": "plan",
                "storage": {
                    "backend": "local",
                    "object_root": "<scratch>/w/object-store",
                },
                "writes": False,
            },
        },
        "plan_r2": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "bytes": 8518600,
                "handoffs": {
                    "eurostat-services-energy-time": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "eurostat-services-relative-prices": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "world-bank-wdi-gdp-resilience-2026-11-26": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                },
                "objects": 53,
                "operation": "plan",
                "storage": {
                    "backend": "r2",
                    "bucket": "example-bucket",
                    "endpoint": (
                        "https://00000000000000000000000000000000.r2.cloudflarestorage.com"
                    ),
                    "key_prefix": "research/raw",
                },
                "writes": False,
            },
        },
        "plan_wrote": [
            "object-store",
        ],
        "prepare": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "bronze_bytes": 8518600,
                "bronze_first": "gdp_deploy_bronze_first_e0000000000000000000000000000001.json",
                "bronze_objects": 53,
                "bronze_replay": "gdp_deploy_bronze_replay_e0000000000000000000000000000002.json",
                "created_at": "2026-12-07T12:00:00+00:00",
                "gold_receipt": "gdp_resilience_gold_d0000000000000000000000000000001.json",
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "handoffs": {
                    "eurostat-services-energy-time": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "eurostat-services-relative-prices": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "world-bank-wdi-gdp-resilience-2026-11-26": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                },
                "prepared_path": (
                    "<scratch>/w/manifests/gdp_deploy_prepared_e000000000000000000000"
                    "0000000003.json"
                ),
                "schema_version": 1,
                "silver_receipt": "gdp_resilience_silver_c0000000000000000000000000000001.json",
                "silver_receipt_sha256": (
                    "5db97bc989c4fad1c8179352d48424f2593914b445dcd13b0e18c0a41bf5a089"
                ),
                "source_inventory_sha256": (
                    "f2d63bdcc994d596c8f17136621c7c1688853e0f41f007a8f909a4f8014bb677"
                ),
                "status": "prepared",
                "storage": {
                    "backend": "local",
                    "object_root": "<scratch>/w/object-store",
                },
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "preview": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "operation": "preview",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
                "writes": False,
            },
        },
        "receipts": {
            "gdp_deploy_bronze_first_e0000000000000000000000000000001.json": (
                "9cba8c1496d55aa8ab814284213f7c522127e047003ef53c4f3ba2fc333019b1"
            ),
            "gdp_deploy_bronze_replay_e0000000000000000000000000000002.json": (
                "a53cf03808962858a5e0fd0fabd646e247778947a3819fc3371a35a5dc9baca9"
            ),
            "gdp_deploy_prepared_e0000000000000000000000000000003.json": (
                "81985fbbfe8e19326c733014d4549b1e3db2cbf3334242c3240ee01175bad8f6"
            ),
            "gdp_resilience_gold_d0000000000000000000000000000001.json": (
                "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
            ),
            "gdp_resilience_silver_c0000000000000000000000000000001.json": (
                "5db97bc989c4fad1c8179352d48424f2593914b445dcd13b0e18c0a41bf5a089"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000001.json": (
                "61428c49d48bab3098b150c8eebb14040b8a4e1c26c5e9f60463d04e407e8b27"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000002.json": (
                "6a09e09c39b93dd6bee3da2d7f3354328a45ab16f211be50dfeebcf0226d36b0"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000003.json": (
                "3f7b8e561ee3f0fdd01c02dacf4195e8c92453bbeed4aa0cb91ecb8369b3b392"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000004.json": (
                "524d09496970427a8507084972608299c7d8fab576cd3e4f55b8b6107828f796"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000005.json": (
                "04d9316b0c233efdc203c6c78f3b8117d081161748604bb46dc24cf4011ee623"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000006.json": (
                "6919d05ff3b472ca793665c0353f97f0360e823cd1dfd52a424b44b9760e9e7a"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000007.json": (
                "dcd79452f89c4bae22dc87d67faff5aa81d31bd99a9be38a6824611c953b5ae6"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000008.json": (
                "81f9829c336fa91205373967ff7c8c4873540fd2287555c8e81bc64f9149c50d"
            ),
        },
        "store_unchanged": True,
    },
    "deploy_command": {
        "endpoint": {
            "log": "3 3e0d49de6c9f4fd774837368cc53ab6c742bf38095c2d4d71ab6974beb5fba5a",
            "status": 1,
            "stderr": (
                "GDP deployment stage incomplete. Inspect private receipts and "
                "target settings; verify the exact vintage before retrying a "
                "possible committed publication.\n"
            ),
            "stdout": "",
        },
        "init_schema": {
            "log": "51 44b45c3f1db297e81edc092c32845a6a4a647a39c120c505c7439d1d404d1d25",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": True,
                "operation": "initialize_schema",
                "schema": "dpl_gdp_v1",
            },
        },
        "init_schema_again": {
            "log": "39 efc6d7493d83aa1a62fd4cf9c44d89e3b7878d6213321b727b0084880bddba48",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": False,
                "operation": "initialize_schema",
                "schema": "dpl_gdp_v1",
            },
        },
        "ledger": [
            {
                "accepted_at": "2026-12-07T12:00:02+00:00",
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "identity": "2ed99659b49cf5f680cf3750f22e66c4266db413bdbbdf3099247daf141569dd",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        ],
        "publish": {
            "log": "182 ca73f157e678cf0ea2c7953c8288fded72f3a78f530c28629f9ba8c864c97752",
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                "created_at": "2026-12-07T12:00:01.250000+00:00",
                "operation": "verify",
                "publication_receipt": (
                    "<scratch>/w/manifests/gdp_deploy_publication_f000000000000000000"
                    "0000000000001.json"
                ),
                "status": "verified",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "verification_receipt": (
                    "<scratch>/w/manifests/gdp_deploy_verification_f00000000000000000"
                    "00000000000002.json"
                ),
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "receipt_examples": [
            {
                "created": True,
                "created_at": "2026-12-07T12:00:00+00:00",
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "operation": "publish",
                "status": "accepted",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
            {
                "acceptance": "59f7091ffa58a0df04737ff1320a32c00d20484df2ec938f1908a9a5c9a3ff57",
                "created_at": "2026-12-07T12:00:01.250000+00:00",
                "operation": "verify",
                "publication_receipt": (
                    "<scratch>/w/manifests/gdp_deploy_publication_f000000000000000000"
                    "0000000000001.json"
                ),
                "status": "verified",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        ],
        "receipts": {
            "gdp_deploy_publication_f0000000000000000000000000000001.json": (
                "2c3b4c758ac3228ad22219cd354fed24f2993733a3f8cb34a9bb8a04d643e265"
            ),
            "gdp_deploy_publication_f0000000000000000000000000000004.json": (
                "de8ec6833dd68218fc4488acbfaac988ee25e45004ed35ef8fb223112209a212"
            ),
            "gdp_deploy_verification_f0000000000000000000000000000002.json": (
                "ef7cb24f17a4b20a6aa54836ac2c460ea78864781b8635ef40420b80912f5839"
            ),
            "gdp_deploy_verification_f0000000000000000000000000000003.json": (
                "3fbd1aae42762ecaffe080d33c864b830c07d4a2c5a82b98c4b22c687e1bc986"
            ),
            "gdp_deploy_verification_f0000000000000000000000000000005.json": (
                "5c9101bc78e332860e3c3b2270bbf5412af37ae87328ab4d8f4d33f5118b02dc"
            ),
        },
        "refusals": [
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the source inventory, "
                    "trusted handoffs and private work root."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the source inventory, "
                    "trusted handoffs and private work root."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select --backend local or "
                    "--backend r2 explicitly."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: argument --backend: invalid "
                    "choice: 's3' (choose from local, r2)"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: --object-root is for the local "
                    "backend only."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the exact preparation "
                    "receipt and full vintage SHA-256."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the exact preparation "
                    "receipt and full vintage SHA-256."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the explicit target, "
                    "database host and database name."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the explicit target, "
                    "database host and database name."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the explicit target, "
                    "database host and database name."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": (
                    "GDP deployment stage incomplete. Inspect private receipts and "
                    "target settings; verify the exact vintage before retrying a "
                    "possible committed publication.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: argument operation: invalid "
                    "choice: 'destroy' (choose from plan, prepare, preview, "
                    "init-schema, publish, verify)"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: unrecognized arguments: "
                    "--work-roo <scratch>/w"
                ),
                "stdout": "",
            },
        ],
        "replay": {
            "log": "177 677c2d266729a7b4b1ebddf090d7b2a565d93064c42c79f1fe19dcde662fc3fc",
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                "created_at": "2026-12-07T12:00:00+00:00",
                "operation": "verify",
                "publication_receipt": (
                    "<scratch>/w/manifests/gdp_deploy_publication_f000000000000000000"
                    "0000000000004.json"
                ),
                "status": "verified",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "verification_receipt": (
                    "<scratch>/w/manifests/gdp_deploy_verification_f00000000000000000"
                    "00000000000005.json"
                ),
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "same_ledger_as_postgres_command": True,
        "verify": {
            "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                "created_at": "2026-12-07T12:00:00+00:00",
                "operation": "verify",
                "publication_receipt": None,
                "status": "verified",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "verification_receipt": (
                    "<scratch>/w/manifests/gdp_deploy_verification_f00000000000000000"
                    "00000000000003.json"
                ),
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "verify_before": {
            "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
            "status": 1,
            "stderr": (
                "GDP deployment stage incomplete. Inspect private receipts and "
                "target settings; verify the exact vintage before retrying a "
                "possible committed publication.\n"
            ),
            "stdout": "",
        },
    },
    "deploy_module": {
        "bronze": [
            None,
            None,
            None,
            "DeploymentError: Bronze replay did not reuse every verified object.",
            "DeploymentError: Incomplete Bronze results.",
            "DeploymentError: Incomplete Bronze results.",
            "DeploymentError: Incomplete Bronze results.",
            "DeploymentError: Bronze byte totals differ.",
            "DeploymentError: Bronze replay did not reuse every verified object.",
            "DeploymentError: Bronze replay did not reuse every verified object.",
        ],
        "deploy_database": {
            "endpoint": {
                "log": "47 598dd0acdf28ca8b2f3aaed7ba43d9e0f68af45a06e8eecb406f38814da4940a",
                "result": "DeploymentError: Connected endpoint differs from the reviewed target.",
            },
            "endpoint_port": {
                "log": "47 598dd0acdf28ca8b2f3aaed7ba43d9e0f68af45a06e8eecb406f38814da4940a",
                "result": "DeploymentError: Connected endpoint differs from the reviewed target.",
            },
            "ledger": {
                "log": "124 6f8b7446eaf5170496197918acd549d3cfcd526b046a4042b822e602501f86cc",
                "result": (
                    "PublicationError: Existing accepted vintage identity differs; refusing repair."
                ),
            },
            "no_reader": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "DeploymentError: Set the dedicated GDP connection variable.",
            },
            "no_writer": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "DeploymentError: Set the dedicated GDP connection variable.",
            },
            "published": {
                "log": "177 677c2d266729a7b4b1ebddf090d7b2a565d93064c42c79f1fe19dcde662fc3fc",
                "result": {
                    "acceptance": (
                        "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b"
                    ),
                    "created_at": "2026-12-07T12:00:01.250000+00:00",
                    "operation": "verify",
                    "publication_receipt": (
                        "<scratch>/w/manifests/gdp_deploy_publication_a000000000000000000"
                        "0000000000001.json"
                    ),
                    "status": "verified",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "verification_receipt": (
                        "<scratch>/w/manifests/gdp_deploy_verification_a00000000000000000"
                        "00000000000002.json"
                    ),
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            "reader_is_admin": {
                "log": "8 e5fd0994a1cae7157e1ea135df1d301c9689bd576ccca87a30f6e2fc3a0ceafa",
                "result": "ReaderError: A dedicated least-privilege reader identity is required.",
            },
            "reader_is_writer": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "DeploymentError: Use different writer and reader logins.",
            },
            "reader_login_insert": {
                "log": "10 e2dc3073dc5a0056fc2fecaa9a6b4bdcbb620badfaddd551925d7c539d79265d",
                "result": "ReaderError: Reader effective table privileges are invalid.",
            },
            "row_changed": {
                "log": "125 d239a400a203ee1b6137302a5168bd9c402c2b81e6adce062843a09c4eba5173",
                "result": "PublicationError: PostgreSQL read-back differs: country_economy_year",
            },
            "same_login": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "DeploymentError: Use different writer and reader logins.",
            },
            "tables": {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "DeploymentError: Prepared table identities differ from Gold evidence.",
            },
            "verify": {
                "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
                "result": {
                    "acceptance": (
                        "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b"
                    ),
                    "created_at": "2026-12-07T12:00:00+00:00",
                    "operation": "verify",
                    "publication_receipt": None,
                    "status": "verified",
                    "tables": {
                        "country_economy_year": {
                            "content_sha256": (
                                "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                            ),
                            "parquet_sha256": (
                                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                            ),
                            "rows": 1023,
                        },
                        "country_wealth_year": {
                            "content_sha256": (
                                "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                            ),
                            "parquet_sha256": (
                                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                            ),
                            "rows": 858,
                        },
                        "eurostat_concentration_year": {
                            "content_sha256": (
                                "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                            ),
                            "parquet_sha256": (
                                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                            ),
                            "rows": 10,
                        },
                        "eurostat_sector_year": {
                            "content_sha256": (
                                "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                            ),
                            "parquet_sha256": (
                                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                            ),
                            "rows": 168,
                        },
                    },
                    "target_id": "local-example-gdp",
                    "verification_receipt": (
                        "<scratch>/w/manifests/gdp_deploy_verification_a00000000000000000"
                        "00000000000001.json"
                    ),
                    "vintage_sha256": (
                        "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                    ),
                },
            },
            "verify_not_accepted": {
                "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
                "result": "VintageNotFound: Selected vintage is not accepted.",
            },
            "writer_is_admin": {
                "log": "52 34d033f5a3d8da69c1c401e7b52177ff5e1803c7e8884db114cdfe85094f2e93",
                "result": "DeploymentError: Use a dedicated non-elevated GDP writer.",
            },
            "writer_login_update": {
                "log": "83 012565050fef61f057d8c988763c26533f39abf4ff9a86718d87472e079df033",
                "result": "DeploymentError: Writer effective privileges are invalid.",
            },
        },
        "dsn": [
            "host=127.0.0.1 port=5432 dbname=example_gdp user=example_reader",
            "host=127.0.0.1 port=5432 dbname=example_gdp user=example_writer",
            "host=127.0.0.1 port=5432 dbname=example_gdp user=example_admin",
            "DeploymentError: Unknown connection role.",
            "DeploymentError: Set the dedicated GDP connection variable.",
            "DeploymentError: Invalid dedicated database connection settings.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            "host=127.0.0.1 port=5432 dbname=example_gdp user=example_reader",
            (
                "host=example.neon.tech port=5432 dbname=example_gdp "
                "user=example_reader sslmode=verify-full"
            ),
            "DeploymentError: Connection settings do not match the reviewed direct target.",
            (
                "host=example.neon.tech port=5432 dbname=example_gdp "
                "user=example_reader sslmode=verify-full"
            ),
            "DeploymentError: Set the dedicated GDP connection variable.",
            "DeploymentError: Local publication must use loopback PostgreSQL.",
        ],
        "preflight": [
            4,
            True,
            "DeploymentError: Unexpected GDP source scope.",
        ],
        "receipt_path": [
            "<scratch>/w/manifests/gdp_resilience_silver_c0000000000000000000000000000001.json",
            "DeploymentError: Unexpected receipt filename.",
            "DeploymentError: Unexpected receipt filename.",
            "DeploymentError: Unexpected receipt filename.",
            "DeploymentError: Prepared receipt checksum mismatch.",
            "DeploymentError: Prepared receipt checksum mismatch.",
            "GoldError: Expected a regular immutable artifact.",
        ],
        "select": [
            [
                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                True,
            ],
            "DeploymentError: Select preparation evidence in the explicit workspace manifests.",
            "DeploymentError: Select a complete preparation receipt.",
            [
                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                True,
            ],
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Preparation differs from the explicit input selection.",
            "DeploymentError: Unexpected receipt filename.",
            "DeploymentError: Prepared receipt checksum mismatch.",
            "DeploymentError: Unexpected receipt filename.",
            "DeploymentError: Prepared receipt checksum mismatch.",
            "KeyError: 'silver_receipt'",
        ],
        "storage": [
            {
                "backend": "local",
                "object_root": "<scratch>/objects",
            },
            "DeploymentError: R2 settings require --backend r2.",
            "DeploymentError: R2 settings require --backend r2.",
            {
                "backend": "r2",
                "bucket": "example-bucket",
                "endpoint": "https://00000000000000000000000000000000.r2.cloudflarestorage.com",
                "key_prefix": "research/raw",
            },
            {
                "backend": "r2",
                "bucket": "example-bucket",
                "endpoint": "https://00000000000000000000000000000000.eu.r2.cloudflarestorage.com",
                "key_prefix": "research/raw",
            },
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
        ],
        "store_calls": [
            [
                [
                    "access_key_id",
                    "example-key-id",
                ],
                [
                    "bucket",
                    "example-bucket",
                ],
                [
                    "endpoint_url",
                    "https://00000000000000000000000000000000.r2.cloudflarestorage.com",
                ],
                [
                    "key_prefix",
                    "research/raw",
                ],
                [
                    "region_name",
                    "auto",
                ],
                [
                    "secret_access_key",
                    "example-secret",
                ],
            ],
        ],
        "stores": [
            "LocalBlobStore",
            "example-store",
            "DeploymentError: Supply the bucket-scoped R2 key pair in the local environment.",
            "DeploymentError: Supply the bucket-scoped R2 key pair in the local environment.",
            "DeploymentError: Supply the bucket-scoped R2 key pair in the local environment.",
            "DeploymentError: Select an explicit private R2 bucket and HTTPS account endpoint.",
        ],
        "targets": [
            None,
            None,
            "DeploymentError: Local publication must use loopback PostgreSQL.",
            "DeploymentError: Select a local-* or neon-dev-* target.",
            "DeploymentError: Select the explicit production GDP target.",
            None,
            "DeploymentError: Select a local-* or neon-dev-* target.",
            None,
            "DeploymentError: Select the reviewed direct Neon hostname.",
            "DeploymentError: Select the reviewed direct Neon hostname.",
            "DeploymentError: Select the reviewed direct Neon hostname.",
            "DeploymentError: Select the exact database and port.",
            "DeploymentError: Select the exact database and port.",
            "DeploymentError: Select the exact database and port.",
        ],
    },
    "postgres_command": {
        "apply": {
            "log": "48 c92957e0ba3ebeaacb7a151afcaa87eb0829e044956b220e9beee998554ccfe0",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": True,
                "operation": "publish",
                "status": "accepted",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "init_schema": {
            "log": "51 44b45c3f1db297e81edc092c32845a6a4a647a39c120c505c7439d1d404d1d25",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": True,
                "operation": "initialize_schema",
                "schema": "dpl_gdp_v1",
            },
        },
        "init_schema_again": {
            "log": "39 efc6d7493d83aa1a62fd4cf9c44d89e3b7878d6213321b727b0084880bddba48",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": False,
                "operation": "initialize_schema",
                "schema": "dpl_gdp_v1",
            },
        },
        "other_target": {
            "log": "39 20a83ad438c316a89cf1ebb2a43eda8e7ed75effe038a673ac692c769322e9cb",
            "status": 1,
            "stderr": (
                "GDP PostgreSQL operation failed; inspect schema and trusted local evidence.\n"
            ),
            "stdout": "",
        },
        "preview": {
            "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
            "status": 0,
            "stderr": "",
            "stdout": {
                "database_connected": False,
                "gold_receipt_sha256": (
                    "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f"
                ),
                "operation": "preview",
                "schema_sha256": (
                    "f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c483c07fa"
                ),
                "tables": {
                    "country_economy_year": 1023,
                    "country_wealth_year": 858,
                    "eurostat_concentration_year": 10,
                    "eurostat_sector_year": 168,
                },
                "target_id": "local-example-gdp",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "refusals": [
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: Use an explicit local-* or neon-dev-* "
                    "target label."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: Use an explicit local-* or neon-dev-* "
                    "target label."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: Select all source inventories, receipts "
                    "and the full vintage SHA-256."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: Select all source inventories, receipts "
                    "and the full vintage SHA-256."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "Invalid Gold selection: Gold receipt differs from the verified "
                    "source/model selection.\n"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Invalid Gold selection: Expected an exact SHA-256.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Set the dedicated development-target DPL_GDP_POSTGRES_WRITER_DSN.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Set the dedicated development-target DPL_GDP_POSTGRES_READER_DSN.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Set the dedicated development-target DPL_GDP_POSTGRES_ADMIN_DSN.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Set the dedicated development-target DPL_GDP_POSTGRES_ADMIN_DSN.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: argument operation: invalid choice: "
                    "'drop' (choose from preview, init-schema, apply, verify)"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: the following arguments are required: "
                    "--target-id"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: the following arguments are required: "
                    "--target-id"
                ),
                "stdout": "",
            },
        ],
        "refused": {
            "log": "1 3e3e735feaa60b4eb3951bcb2321907374056d61f8044cd575a9da493375770e",
            "status": 1,
            "stderr": (
                "GDP PostgreSQL operation failed; inspect schema and trusted local evidence.\n"
            ),
            "stdout": "",
        },
        "replay": {
            "log": "43 bca9a769dd7b6aba4bfd1afd5ddd617178caa3d71c23228dd0d3d3bb377fc815",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": False,
                "operation": "publish",
                "status": "accepted",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "verify": {
            "log": "42 0331289cb2f91af885a9f2759a3acab93650564d080824caa37618aee1c16941",
            "status": 0,
            "stderr": "",
            "stdout": {
                "created": False,
                "operation": "verify",
                "status": "verified",
                "tables": {
                    "country_economy_year": {
                        "content_sha256": (
                            "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                        ),
                        "parquet_sha256": (
                            "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                        ),
                        "rows": 1023,
                    },
                    "country_wealth_year": {
                        "content_sha256": (
                            "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                        ),
                        "parquet_sha256": (
                            "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                        ),
                        "rows": 858,
                    },
                    "eurostat_concentration_year": {
                        "content_sha256": (
                            "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                        ),
                        "parquet_sha256": (
                            "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                        ),
                        "rows": 10,
                    },
                    "eurostat_sector_year": {
                        "content_sha256": (
                            "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                        ),
                        "parquet_sha256": (
                            "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                        ),
                        "rows": 168,
                    },
                },
                "target_id": "local-example-gdp",
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
    },
    "publication": {
        "identity": {
            "inputs": [
                {
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "rows": 6006,
                    "sha256": "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944",
                    "table": "cwon_observations",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "manifest_sha256": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "rows": 216,
                    "sha256": "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc",
                    "table": "nama_10_a10",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "manifest_sha256": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "rows": 48,
                    "sha256": "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6",
                    "table": "nama_10_a10_e",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "manifest_sha256": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "rows": 200,
                    "sha256": "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e",
                    "table": "nama_10_a64",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "manifest_sha256": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "rows": 50,
                    "sha256": "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7",
                    "table": "nama_10_a64_e",
                },
                {
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "manifest_sha256": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "rows": 8184,
                    "sha256": "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8",
                    "table": "wdi_observations",
                },
            ],
            "model_version": 1,
            "schema_sha256": "f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c483c07fa",
            "source_attribution": [
                {
                    "citation": "Example publisher, eurostat-services-energy-time (2026)",
                    "dataset_id": "eurostat-services-energy-time",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-energy-time",
                    },
                },
                {
                    "citation": "Example publisher, eurostat-services-relative-prices (2026)",
                    "dataset_id": "eurostat-services-relative-prices",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-relative-prices",
                    },
                },
                {
                    "citation": (
                        "Example publisher, world-bank-cwon-2024-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": (
                            "https://example.org/world-bank-cwon-2024-gdp-resilience-2026-11-26"
                        ),
                    },
                },
                {
                    "citation": (
                        "Example publisher, world-bank-wdi-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/world-bank-wdi-gdp-resilience-2026-11-26",
                    },
                },
            ],
            "sql_sha256": {
                "country_economy_year": (
                    "fe0053605220ecc998c89f4e58635e29b9362d91bd58dc9430ab9bceaf078a4d"
                ),
                "country_wealth_year": (
                    "6913d52541556f25d9de5929cdbccd964c86d3f46e7f69fc3c9ce36d436ed7a8"
                ),
                "eurostat_concentration_year": (
                    "18a640cefeef439f2bc7a82516a0f304b1e5215add62890c05f87d335399a495"
                ),
                "eurostat_sector_year": (
                    "b027f7e9b8dfaf79a9a1912abdc83fea50db35bb1b66f4c85a731588b858a5d9"
                ),
            },
            "tables": {
                "country_economy_year": {
                    "content_sha256": (
                        "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                    ),
                    "parquet_sha256": (
                        "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                    ),
                    "rows": 1023,
                },
                "country_wealth_year": {
                    "content_sha256": (
                        "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                    ),
                    "parquet_sha256": (
                        "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                    ),
                    "rows": 858,
                },
                "eurostat_concentration_year": {
                    "content_sha256": (
                        "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                    ),
                    "parquet_sha256": (
                        "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                    ),
                    "rows": 10,
                },
                "eurostat_sector_year": {
                    "content_sha256": (
                        "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                    ),
                    "parquet_sha256": (
                        "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                    ),
                    "rows": 168,
                },
            },
            "target_id": "local-example-gdp",
            "vintage_sha256": "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
        },
        "load": [
            "PublicationError: Gold artifact checksum differs from receipt.",
            "PublicationError: Gold artifact schema differs from v1 contract.",
            "PublicationError: Row width or vintage mismatch.",
        ],
        "plan": {
            "artifacts": [
                [
                    "country_economy_year",
                    (
                        "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                        "a3131b75ac62c34b11c3d8f998862771d55/country_economy_year.parquet"
                    ),
                    "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a",
                ],
                [
                    "country_wealth_year",
                    (
                        "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                        "a3131b75ac62c34b11c3d8f998862771d55/country_wealth_year.parquet"
                    ),
                    "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5",
                ],
                [
                    "eurostat_sector_year",
                    (
                        "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                        "a3131b75ac62c34b11c3d8f998862771d55/eurostat_sector_year.parquet"
                    ),
                    "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69",
                ],
                [
                    "eurostat_concentration_year",
                    (
                        "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                        "a3131b75ac62c34b11c3d8f998862771d55/eurostat_concentration_year."
                        "parquet"
                    ),
                    "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da",
                ],
            ],
            "attribution": [
                {
                    "citation": "Example publisher, eurostat-services-energy-time (2026)",
                    "dataset_id": "eurostat-services-energy-time",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-energy-time",
                    },
                },
                {
                    "citation": "Example publisher, eurostat-services-relative-prices (2026)",
                    "dataset_id": "eurostat-services-relative-prices",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-relative-prices",
                    },
                },
                {
                    "citation": (
                        "Example publisher, world-bank-cwon-2024-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": (
                            "https://example.org/world-bank-cwon-2024-gdp-resilience-2026-11-26"
                        ),
                    },
                },
                {
                    "citation": (
                        "Example publisher, world-bank-wdi-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/world-bank-wdi-gdp-resilience-2026-11-26",
                    },
                },
            ],
            "inputs": [
                {
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "rows": 6006,
                    "sha256": "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944",
                    "table": "cwon_observations",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "manifest_sha256": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "rows": 216,
                    "sha256": "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc",
                    "table": "nama_10_a10",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "manifest_sha256": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "rows": 48,
                    "sha256": "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6",
                    "table": "nama_10_a10_e",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "manifest_sha256": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "rows": 200,
                    "sha256": "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e",
                    "table": "nama_10_a64",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "manifest_sha256": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "rows": 50,
                    "sha256": "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7",
                    "table": "nama_10_a64_e",
                },
                {
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "manifest_sha256": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "rows": 8184,
                    "sha256": "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8",
                    "table": "wdi_observations",
                },
            ],
            "receipt_sha256": "adae0da469ef3780c7b9562edb5baabee563ed3da64f493290d90229f5550d4f",
            "sql_sha256": {
                "country_economy_year": (
                    "fe0053605220ecc998c89f4e58635e29b9362d91bd58dc9430ab9bceaf078a4d"
                ),
                "country_wealth_year": (
                    "6913d52541556f25d9de5929cdbccd964c86d3f46e7f69fc3c9ce36d436ed7a8"
                ),
                "eurostat_concentration_year": (
                    "18a640cefeef439f2bc7a82516a0f304b1e5215add62890c05f87d335399a495"
                ),
                "eurostat_sector_year": (
                    "b027f7e9b8dfaf79a9a1912abdc83fea50db35bb1b66f4c85a731588b858a5d9"
                ),
            },
            "vintage": "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
        },
        "select": [
            "PublicationError: Expected an exact SHA-256.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Expected an exact SHA-256.",
            "FileNotFoundError: [Errno 2] No such file or directory: '<scratch>/missing.json'",
            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Gold receipt differs from the verified source/model selection.",
            "PublicationError: Invalid Gold output inventory.",
            "PublicationError: Invalid Gold output inventory.",
            "PublicationError: Incomplete or duplicated Gold table inventory.",
            "PublicationError: Incomplete or duplicated Gold table inventory.",
            "PublicationError: Unexpected Gold output coverage.",
            "PublicationError: Unexpected Gold output coverage.",
            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
            "PublicationError: Expected an exact SHA-256.",
            "PublicationError: Expected an exact SHA-256.",
        ],
        "tables": {
            "country_economy_year": {
                "content_sha256": (
                    "434e2f60e400398acd6a613b5e44df42f682a1a5609eb25286af784e73b224e1"
                ),
                "first": [
                    "AUT",
                    1995,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    0,
                    0,
                    8,
                    "absent",
                    "absent",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "last": [
                    "USA",
                    2025,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    0,
                    0,
                    8,
                    "absent",
                    "absent",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "rows": 1023,
                "sha256": "c90e26d67935ff505e6db59350c728d1ebf6e85346bbe02a6c75d31d33bfac2d",
            },
            "country_wealth_year": {
                "content_sha256": (
                    "44c8b9dc3812fcd1cac2e8c818eb5a0356924950b024541354377409c0026390"
                ),
                "first": [
                    "AUT",
                    1995,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "absent",
                    0,
                    0,
                    7,
                    "real_chained_2019_usd_per_capita",
                    None,
                    None,
                    None,
                    False,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "last": [
                    "USA",
                    2020,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "absent",
                    0,
                    0,
                    7,
                    "real_chained_2019_usd_per_capita",
                    None,
                    None,
                    None,
                    False,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "rows": 858,
                "sha256": "7275192240f34ef67ca9381dd36c9acff8373b06260c676623bd2d7e1466ae47",
            },
            "eurostat_concentration_year": {
                "content_sha256": (
                    "d64323feb2e6635668b3b2e681fc55b2b1f778430e9917b5d10a33ccbdb00ad6"
                ),
                "first": [
                    "a10",
                    "EU27_2020",
                    2023,
                    10,
                    10,
                    10,
                    5000.0,
                    5000.0,
                    0.0,
                    True,
                    0.1396,
                    7.163323782234957,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "last": [
                    "a64",
                    "PT",
                    2025,
                    20,
                    20,
                    20,
                    110.0,
                    100.0,
                    9.090909090909092,
                    False,
                    None,
                    None,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "rows": 10,
                "sha256": "f4b4fd106e232c7af64b9fef8db863bdd83f0021537dfb8b662ef0a832fb2193",
            },
            "eurostat_sector_year": {
                "content_sha256": (
                    "ed85a8000c7515c89e7530dc043c88f1daf59a1fbe1be20f34643171577b7514"
                ),
                "first": [
                    "a10",
                    "EU27_2020",
                    2023,
                    "A",
                    100.0,
                    None,
                    "observed",
                    "absent",
                    "",
                    "",
                    5000.0,
                    True,
                    4000.0,
                    "observed",
                    "e",
                    2.0,
                    None,
                    None,
                    None,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "last": [
                    "a64",
                    "PT",
                    2025,
                    "TOTAL",
                    110.0,
                    None,
                    "observed",
                    "explicit_null",
                    "",
                    "",
                    110.0,
                    False,
                    3120.0,
                    "observed",
                    "",
                    100.0,
                    None,
                    None,
                    None,
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
                ],
                "rows": 168,
                "sha256": "10d4624e20da788a3be27fffd184806c0f18312319e37e8c17f7e69dececb89a",
            },
        },
    },
    "reader": {
        "constructor": [
            "GDPReader",
            "SelectionError: Select a dedicated reader and exact target.",
            "SelectionError: Select a dedicated reader and exact target.",
            "SelectionError: Select a dedicated reader and exact target.",
            "SelectionError: Select a dedicated reader and exact target.",
            "GDPReader",
            "ReaderError: Incomplete trusted Gold baseline.",
            "ReaderError: Incomplete trusted Gold baseline.",
        ],
        "discover": {
            "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
            "result": [
                "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
            ],
        },
        "page_refusals": [
            "ReaderError: Invalid year in reconciled table.",
            "SelectionError: Invalid page bounds.",
        ],
        "pages": [
            {
                "limit": 2,
                "offset": 1,
                "rows": [
                    {
                        "agriculture_pct_gdp": 7.25,
                        "country_iso3": "PRT",
                        "effective_four_sectors": 1.6758730759866909,
                        "effective_three_sectors": 1.611151565588266,
                        "gdp_ppp_intl_dollars": 1721875000000.0,
                        "gdp_ppp_per_capita_intl_dollars": 45673.07692307692,
                        "hhi_four_sectors": 0.5967038997933884,
                        "hhi_three_broad_sectors": 0.6206740702479339,
                        "indicators_absent": 0,
                        "indicators_explicit_null": 0,
                        "indicators_observed": 8,
                        "industry_pct_gdp": 70.6875,
                        "manufacturing_pct_gdp": 40.78125,
                        "nominal_gdp_per_capita_usd": 24038.46153846154,
                        "nominal_gdp_usd": 906250000000.0,
                        "nonmanufacturing_industry_pct_gdp": 29.90625,
                        "population": 37700000.0,
                        "population_presence": "observed",
                        "real_gdp_2015_usd": 815625000000.0,
                        "real_gdp_per_capita_2015_usd": 21634.615384615383,
                        "real_gdp_per_capita_yoy_pct": 0.0,
                        "real_gdp_presence": "observed",
                        "real_gdp_yoy_pct": 3.571428571428581,
                        "sector_sum_pct_gdp": 319.0,
                        "services_pct_gdp": 241.0625,
                        "unallocated_pct_gdp": -219.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2023,
                    },
                    {
                        "agriculture_pct_gdp": 7.5,
                        "country_iso3": "PRT",
                        "effective_four_sectors": 1.6758730759866909,
                        "effective_three_sectors": 1.611151565588266,
                        "gdp_ppp_intl_dollars": 1781250000000.0,
                        "gdp_ppp_per_capita_intl_dollars": 45673.07692307692,
                        "hhi_four_sectors": 0.5967038997933884,
                        "hhi_three_broad_sectors": 0.6206740702479339,
                        "indicators_absent": 0,
                        "indicators_explicit_null": 0,
                        "indicators_observed": 8,
                        "industry_pct_gdp": 73.125,
                        "manufacturing_pct_gdp": 42.1875,
                        "nominal_gdp_per_capita_usd": 24038.46153846154,
                        "nominal_gdp_usd": 937500000000.0,
                        "nonmanufacturing_industry_pct_gdp": 30.9375,
                        "population": 39000000.0,
                        "population_presence": "observed",
                        "real_gdp_2015_usd": 843750000000.0,
                        "real_gdp_per_capita_2015_usd": 21634.615384615383,
                        "real_gdp_per_capita_yoy_pct": 0.0,
                        "real_gdp_presence": "observed",
                        "real_gdp_yoy_pct": 3.4482758620689724,
                        "sector_sum_pct_gdp": 330.0,
                        "services_pct_gdp": 249.375,
                        "unallocated_pct_gdp": -230.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2024,
                    },
                ],
                "table": "country_economy_year",
                "total": 3,
            },
            {
                "limit": 3,
                "offset": 0,
                "rows": [
                    {
                        "bulgaria_1996_baseline_flag": False,
                        "country_iso3": "BGR",
                        "foreign_assets_pc": 937.5,
                        "foreign_liabilities_pc": 781.25,
                        "human_capital_pc": 7812.5,
                        "indicators_absent": 0,
                        "indicators_explicit_null": 0,
                        "indicators_observed": 7,
                        "nonrenewable_natural_capital_pc": 15.625,
                        "produced_capital_pc": 3750.0,
                        "real_gdp_per_capita_2015_usd": None,
                        "real_gdp_per_capita_yoy_pct": None,
                        "real_wealth_pc_chained_2019_usd": 12500.0,
                        "real_wealth_per_capita_yoy_pct": None,
                        "renewable_natural_capital_pc": 468.75,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "wealth_presence": "observed",
                        "wealth_unit": "real_chained_2019_usd_per_capita",
                        "year": 1995,
                    },
                    {
                        "bulgaria_1996_baseline_flag": True,
                        "country_iso3": "BGR",
                        "foreign_assets_pc": 1875.0,
                        "foreign_liabilities_pc": 1562.5,
                        "human_capital_pc": 15625.0,
                        "indicators_absent": 0,
                        "indicators_explicit_null": 0,
                        "indicators_observed": 7,
                        "nonrenewable_natural_capital_pc": 31.25,
                        "produced_capital_pc": 7500.0,
                        "real_gdp_per_capita_2015_usd": None,
                        "real_gdp_per_capita_yoy_pct": None,
                        "real_wealth_pc_chained_2019_usd": 25000.0,
                        "real_wealth_per_capita_yoy_pct": 100.0,
                        "renewable_natural_capital_pc": 937.5,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "wealth_presence": "observed",
                        "wealth_unit": "real_chained_2019_usd_per_capita",
                        "year": 1996,
                    },
                    {
                        "bulgaria_1996_baseline_flag": False,
                        "country_iso3": "BGR",
                        "foreign_assets_pc": 2812.5,
                        "foreign_liabilities_pc": 2343.75,
                        "human_capital_pc": 23437.5,
                        "indicators_absent": 0,
                        "indicators_explicit_null": 0,
                        "indicators_observed": 7,
                        "nonrenewable_natural_capital_pc": 46.875,
                        "produced_capital_pc": 11250.0,
                        "real_gdp_per_capita_2015_usd": None,
                        "real_gdp_per_capita_yoy_pct": None,
                        "real_wealth_pc_chained_2019_usd": 37500.0,
                        "real_wealth_per_capita_yoy_pct": 50.0,
                        "renewable_natural_capital_pc": 1406.25,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "wealth_presence": "observed",
                        "wealth_unit": "real_chained_2019_usd_per_capita",
                        "year": 1997,
                    },
                ],
                "table": "country_wealth_year",
                "total": 3,
            },
            {
                "limit": 2,
                "offset": 3,
                "rows": [
                    {
                        "geo": "PT",
                        "gva_share_pct": 0.9090909090909091,
                        "hours_flag": "",
                        "hours_presence": "observed",
                        "hours_thousand": 31.200000000000003,
                        "level": "a64",
                        "nominal_flag": "",
                        "nominal_gva_million_eur": 1.0,
                        "nominal_presence": "observed",
                        "partition_member": True,
                        "productivity_yoy_pct": None,
                        "real_flag": "",
                        "real_gva_clv2020_million_eur": None,
                        "real_gva_per_hour_eur": None,
                        "real_gva_yoy_pct": None,
                        "real_presence": "explicit_null",
                        "sector": "B",
                        "total_nominal_gva_million_eur": 110.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2025,
                    },
                    {
                        "geo": "PT",
                        "gva_share_pct": 14.0,
                        "hours_flag": "",
                        "hours_presence": "observed",
                        "hours_thousand": 420.0,
                        "level": "a64",
                        "nominal_flag": "",
                        "nominal_gva_million_eur": 14.0,
                        "nominal_presence": "observed",
                        "partition_member": True,
                        "productivity_yoy_pct": None,
                        "real_flag": "",
                        "real_gva_clv2020_million_eur": 13.299999999999999,
                        "real_gva_per_hour_eur": 31.66666666666666,
                        "real_gva_yoy_pct": None,
                        "real_presence": "observed",
                        "sector": "C",
                        "total_nominal_gva_million_eur": 100.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2024,
                    },
                ],
                "table": "eurostat_sector_year",
                "total": 48,
            },
            {
                "limit": 3,
                "offset": 0,
                "rows": [
                    {
                        "geo": "EU27_2020",
                        "gva_share_pct": 2.0,
                        "hours_flag": "e",
                        "hours_presence": "observed",
                        "hours_thousand": 4000.0,
                        "level": "a10",
                        "nominal_flag": "",
                        "nominal_gva_million_eur": 100.0,
                        "nominal_presence": "observed",
                        "partition_member": True,
                        "productivity_yoy_pct": None,
                        "real_flag": "",
                        "real_gva_clv2020_million_eur": None,
                        "real_gva_per_hour_eur": None,
                        "real_gva_yoy_pct": None,
                        "real_presence": "absent",
                        "sector": "A",
                        "total_nominal_gva_million_eur": 5000.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2023,
                    },
                    {
                        "geo": "EU27_2020",
                        "gva_share_pct": 2.0,
                        "hours_flag": "e",
                        "hours_presence": "observed",
                        "hours_thousand": 4080.0,
                        "level": "a10",
                        "nominal_flag": "",
                        "nominal_gva_million_eur": 105.0,
                        "nominal_presence": "observed",
                        "partition_member": True,
                        "productivity_yoy_pct": None,
                        "real_flag": "",
                        "real_gva_clv2020_million_eur": None,
                        "real_gva_per_hour_eur": None,
                        "real_gva_yoy_pct": None,
                        "real_presence": "absent",
                        "sector": "A",
                        "total_nominal_gva_million_eur": 5250.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2024,
                    },
                    {
                        "geo": "EU27_2020",
                        "gva_share_pct": 2.0000000000000004,
                        "hours_flag": "",
                        "hours_presence": "absent",
                        "hours_thousand": None,
                        "level": "a10",
                        "nominal_flag": "p",
                        "nominal_gva_million_eur": 110.00000000000001,
                        "nominal_presence": "observed",
                        "partition_member": True,
                        "productivity_yoy_pct": None,
                        "real_flag": "",
                        "real_gva_clv2020_million_eur": None,
                        "real_gva_per_hour_eur": None,
                        "real_gva_yoy_pct": None,
                        "real_presence": "absent",
                        "sector": "A",
                        "total_nominal_gva_million_eur": 5500.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2025,
                    },
                ],
                "table": "eurostat_sector_year",
                "total": 5,
            },
            {
                "limit": 3,
                "offset": 4,
                "rows": [
                    {
                        "complete_partition": True,
                        "effective_sectors": 7.163323782234959,
                        "expected_sectors": 10,
                        "geo": "PT",
                        "hhi": 0.13959999999999997,
                        "level": "a10",
                        "observed_sector_sum": 105.00000000000001,
                        "observed_sectors": 10,
                        "partition_rows": 10,
                        "reported_total_gva": 105.0,
                        "residual_pct_total": -1.3534147347811431e-14,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2024,
                    },
                    {
                        "complete_partition": False,
                        "effective_sectors": None,
                        "expected_sectors": 10,
                        "geo": "PT",
                        "hhi": None,
                        "level": "a10",
                        "observed_sector_sum": 94.60000000000001,
                        "observed_sectors": 8,
                        "partition_rows": 10,
                        "reported_total_gva": 110.00000000000001,
                        "residual_pct_total": None,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2025,
                    },
                    {
                        "complete_partition": True,
                        "effective_sectors": 14.084507042253522,
                        "expected_sectors": 20,
                        "geo": "EU27_2020",
                        "hhi": 0.071,
                        "level": "a64",
                        "observed_sector_sum": 5000.0,
                        "observed_sectors": 20,
                        "partition_rows": 20,
                        "reported_total_gva": 5000.0,
                        "residual_pct_total": 0.0,
                        "vintage_sha256": (
                            "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                        ),
                        "year": 2024,
                    },
                ],
                "table": "eurostat_concentration_year",
                "total": 10,
            },
            {
                "limit": 100,
                "offset": 100000,
                "rows": [],
                "table": "country_economy_year",
                "total": 31,
            },
        ],
        "read": [
            {
                "log": "46 4c8e75d82a7236b093d4ebba4c8379bb6684c8c6074fc6a7929441bdea1a1cac",
                "result": {
                    "limit": 2,
                    "offset": 0,
                    "rows": [
                        {
                            "agriculture_pct_gdp": None,
                            "country_iso3": "PRT",
                            "effective_four_sectors": None,
                            "effective_three_sectors": None,
                            "gdp_ppp_intl_dollars": None,
                            "gdp_ppp_per_capita_intl_dollars": None,
                            "hhi_four_sectors": None,
                            "hhi_three_broad_sectors": None,
                            "indicators_absent": 8,
                            "indicators_explicit_null": 0,
                            "indicators_observed": 0,
                            "industry_pct_gdp": None,
                            "manufacturing_pct_gdp": None,
                            "nominal_gdp_per_capita_usd": None,
                            "nominal_gdp_usd": None,
                            "nonmanufacturing_industry_pct_gdp": None,
                            "population": None,
                            "population_presence": "absent",
                            "real_gdp_2015_usd": None,
                            "real_gdp_per_capita_2015_usd": None,
                            "real_gdp_per_capita_yoy_pct": None,
                            "real_gdp_presence": "absent",
                            "real_gdp_yoy_pct": None,
                            "sector_sum_pct_gdp": None,
                            "services_pct_gdp": None,
                            "unallocated_pct_gdp": None,
                            "vintage_sha256": (
                                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                            ),
                            "year": 1995,
                        },
                        {
                            "agriculture_pct_gdp": None,
                            "country_iso3": "PRT",
                            "effective_four_sectors": None,
                            "effective_three_sectors": None,
                            "gdp_ppp_intl_dollars": None,
                            "gdp_ppp_per_capita_intl_dollars": None,
                            "hhi_four_sectors": None,
                            "hhi_three_broad_sectors": None,
                            "indicators_absent": 8,
                            "indicators_explicit_null": 0,
                            "indicators_observed": 0,
                            "industry_pct_gdp": None,
                            "manufacturing_pct_gdp": None,
                            "nominal_gdp_per_capita_usd": None,
                            "nominal_gdp_usd": None,
                            "nonmanufacturing_industry_pct_gdp": None,
                            "population": None,
                            "population_presence": "absent",
                            "real_gdp_2015_usd": None,
                            "real_gdp_per_capita_2015_usd": None,
                            "real_gdp_per_capita_yoy_pct": None,
                            "real_gdp_presence": "absent",
                            "real_gdp_yoy_pct": None,
                            "sector_sum_pct_gdp": None,
                            "services_pct_gdp": None,
                            "unallocated_pct_gdp": None,
                            "vintage_sha256": (
                                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                            ),
                            "year": 1996,
                        },
                    ],
                    "table": "country_economy_year",
                    "total": 31,
                    "vintage": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                },
            },
            {
                "log": "46 6cb2c81c0aa4bb57693c9565e804ec98158fefe16e21c9f20d9bf85f4dfacd08",
                "result": {
                    "limit": 1,
                    "offset": 0,
                    "rows": [
                        {
                            "bulgaria_1996_baseline_flag": False,
                            "country_iso3": "BGR",
                            "foreign_assets_pc": 937.5,
                            "foreign_liabilities_pc": 781.25,
                            "human_capital_pc": 7812.5,
                            "indicators_absent": 0,
                            "indicators_explicit_null": 0,
                            "indicators_observed": 7,
                            "nonrenewable_natural_capital_pc": 15.625,
                            "produced_capital_pc": 3750.0,
                            "real_gdp_per_capita_2015_usd": None,
                            "real_gdp_per_capita_yoy_pct": None,
                            "real_wealth_pc_chained_2019_usd": 12500.0,
                            "real_wealth_per_capita_yoy_pct": None,
                            "renewable_natural_capital_pc": 468.75,
                            "vintage_sha256": (
                                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                            ),
                            "wealth_presence": "observed",
                            "wealth_unit": "real_chained_2019_usd_per_capita",
                            "year": 1995,
                        },
                    ],
                    "table": "country_wealth_year",
                    "total": 26,
                    "vintage": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                },
            },
            {
                "log": "46 41c5d15d10066a41528383a12b9b2f8f4539baaf1b76e5fdd1b02bef7ad92428",
                "result": {
                    "limit": 1,
                    "offset": 5,
                    "rows": [
                        {
                            "geo": "PT",
                            "gva_share_pct": 19.999999999999996,
                            "hours_flag": "",
                            "hours_presence": "absent",
                            "hours_thousand": None,
                            "level": "a10",
                            "nominal_flag": "p",
                            "nominal_gva_million_eur": 22.0,
                            "nominal_presence": "observed",
                            "partition_member": True,
                            "productivity_yoy_pct": None,
                            "real_flag": "",
                            "real_gva_clv2020_million_eur": 19.8,
                            "real_gva_per_hour_eur": None,
                            "real_gva_yoy_pct": 4.761904761904745,
                            "real_presence": "observed",
                            "sector": "B-E",
                            "total_nominal_gva_million_eur": 110.00000000000001,
                            "vintage_sha256": (
                                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                            ),
                            "year": 2025,
                        },
                    ],
                    "table": "eurostat_sector_year",
                    "total": 84,
                    "vintage": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                },
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "VintageNotFound: Requested vintage is not configured.",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "result": "SelectionError: Invalid filter for this table: geo",
            },
        ],
        "unavailable": {
            "accepted_at": {
                "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
                "result": "ReaderError: Invalid acceptance timestamp.",
            },
            "admin": {
                "log": "9 d0a120fe3813b53f183ca22121f2ec0401214d27c5262ce5226765bd5715ac78",
                "result": "ReaderError: A dedicated least-privilege reader identity is required.",
            },
            "column_type": {
                "log": "25 5096d73707b7902860ff8c8494f25fe9740d230936827c714d7249faf91a92a5",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "contract": {
                "log": "16 8cb470df870fda93cc30aed7308c7dd7ea679cb3b0a0bcb6c8a7a602f13261a0",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "foreign_key": {
                "log": "29 aca827ed03d3c8e5d3209609a727ac2924c4c6d5082c51241a9c8b0cc2adb814",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "ledger": {
                "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
                "result": "ReaderError: Publication ledger differs from trusted Gold evidence.",
            },
            "not_accepted": {
                "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
                "result": "VintageNotFound: Selected vintage is not accepted.",
            },
            "not_accepted_read": {
                "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
                "result": "VintageNotFound: Selected vintage is not accepted.",
            },
            "primary_key": {
                "log": "26 f559293dae74a9b01c819a9dcb25aba3e8f46c8eaf1f26b78f6ff766ade89943",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "production": {
                "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
                "result": "ReaderError: Publication ledger differs from trusted Gold evidence.",
            },
            "production_ledger": {
                "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
                "result": [
                    "27c460c11197a05fab7a857e0d6f06c9ae7208325e460b3cf287b2f505a4bf2b",
                ],
            },
            "reader_login_insert": {
                "log": "11 61281c7e385ee3f4e33aaa8dfb9b21dd92eb82cfd9f4f9e41558d179aa4bce41",
                "result": "ReaderError: Reader effective table privileges are invalid.",
            },
            "reader_select": {
                "log": "12 953c311ed30cb8657fbbcd62e6d8a4fcb98a4a505784b0142c563e88e7f0f466",
                "result": "ReaderError: Reader effective table privileges are invalid.",
            },
            "refused": {
                "log": "1 3e3e735feaa60b4eb3951bcb2321907374056d61f8044cd575a9da493375770e",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "row_added": {
                "log": "46 73d5d13152a4a2fdbc142b273e853b6ecbe191c53eb740a54ea1057df9631402",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "row_changed": {
                "log": "46 73d5d13152a4a2fdbc142b273e853b6ecbe191c53eb740a54ea1057df9631402",
                "result": (
                    "ReaderError: Accepted table no longer reconciles with trusted evidence."
                ),
            },
            "row_changed_read": {
                "log": "46 73d5d13152a4a2fdbc142b273e853b6ecbe191c53eb740a54ea1057df9631402",
                "result": (
                    "ReaderError: Accepted table no longer reconciles with trusted evidence."
                ),
            },
            "row_changed_read_other_table": {
                "log": "46 6cb2c81c0aa4bb57693c9565e804ec98158fefe16e21c9f20d9bf85f4dfacd08",
                "result": {
                    "limit": 1,
                    "offset": 0,
                    "rows": [
                        {
                            "bulgaria_1996_baseline_flag": False,
                            "country_iso3": "BGR",
                            "foreign_assets_pc": 937.5,
                            "foreign_liabilities_pc": 781.25,
                            "human_capital_pc": 7812.5,
                            "indicators_absent": 0,
                            "indicators_explicit_null": 0,
                            "indicators_observed": 7,
                            "nonrenewable_natural_capital_pc": 15.625,
                            "produced_capital_pc": 3750.0,
                            "real_gdp_per_capita_2015_usd": None,
                            "real_gdp_per_capita_yoy_pct": None,
                            "real_wealth_pc_chained_2019_usd": 12500.0,
                            "real_wealth_per_capita_yoy_pct": None,
                            "renewable_natural_capital_pc": 468.75,
                            "vintage_sha256": (
                                "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                            ),
                            "wealth_presence": "observed",
                            "wealth_unit": "real_chained_2019_usd_per_capita",
                            "year": 1995,
                        },
                    ],
                    "table": "country_wealth_year",
                    "total": 26,
                    "vintage": "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                },
            },
            "row_removed": {
                "log": "46 73d5d13152a4a2fdbc142b273e853b6ecbe191c53eb740a54ea1057df9631402",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "trigger": {
                "log": "27 3a9c5ab3061050fd882219c5f162a0acd3f0f908420fd5c341cdc4e01874e89b",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
            "writer": {
                "log": "9 f510751241fc3e43b29278f5b3323769b4349ca527da3fcb15c0cddf3893be4c",
                "result": "ReaderError: A dedicated least-privilege reader identity is required.",
            },
            "writer_login_update": {
                "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
                "result": [
                    "e1d490c075f69860af4e4cdc46f5726157ab1603ba14f5230b72a5c082ede38b",
                ],
            },
            "writer_update": {
                "log": "28 87fe9396183faa9be1f7f7aa484d6dd9840f11d4423ec0817bb100c1b728d076",
                "result": "ReaderError: Accepted GDP data is unavailable or invalid.",
            },
        },
        "validate": [
            None,
            "SelectionError: Unknown research table.",
            "SelectionError: Select the full vintage SHA-256.",
            "SelectionError: Select the full vintage SHA-256.",
            "SelectionError: Invalid filter for this table: country_iso3",
            "SelectionError: Invalid filter for this table: country_iso3",
            "SelectionError: Invalid filter for this table: geo",
            "SelectionError: Invalid filter for this table: sector",
            "SelectionError: Invalid filter for this table: level",
            "SelectionError: Years must be integers between 1995 and 2025.",
            "SelectionError: Years must be integers between 1995 and 2025.",
            "SelectionError: Years must be integers between 1995 and 2025.",
            "SelectionError: Years must be integers between 1995 and 2025.",
            "SelectionError: Start year must not exceed end year.",
            None,
            "SelectionError: Invalid page bounds.",
            "SelectionError: Invalid page bounds.",
            "SelectionError: Invalid page bounds.",
            "SelectionError: Invalid page bounds.",
            "SelectionError: Invalid page bounds.",
            None,
            "SelectionError: Invalid filter for this table: geo",
            "SelectionError: Invalid filter for this table: geo",
            "SelectionError: Invalid filter for this table: level",
            "SelectionError: Invalid filter for this table: sector",
            None,
            "SelectionError: Invalid filter for this table: sector",
            "SelectionError: Invalid filter for this table: level",
        ],
    },
    "reader_command": {
        "production": {
            "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
            "served": {
                "app": "FastAPI",
                "health": [
                    200,
                    {
                        "status": "ok",
                    },
                ],
                "settings": {
                    "host": "127.0.0.1",
                    "port": 8001,
                    "proxy_headers": False,
                },
                "vintages": [
                    200,
                    "81f809c5c5a17fc94bc4db2320745846621b7c9a497988fe0771da0557b9f283",
                ],
            },
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "production_local_ledger": {
            "log": "45 75fa0d308531a29c96574674f4991d4ee7a9feaad16587cbfb2a15270a29b97e",
            "served": {
                "app": "FastAPI",
                "health": [
                    200,
                    {
                        "status": "ok",
                    },
                ],
                "settings": {
                    "host": "127.0.0.1",
                    "port": 65535,
                    "proxy_headers": False,
                },
                "vintages": [
                    503,
                    {
                        "detail": "Accepted GDP data is unavailable or invalid.",
                    },
                ],
            },
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "refusals": [
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Port must be "
                    "between 1 and 65535."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Port must be "
                    "between 1 and 65535."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Select the "
                    "reviewed production host and database."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Explicit "
                    "production host and database require --production."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Explicit "
                    "production host and database require --production."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Set the "
                    "dedicated DPL_GDP_POSTGRES_READER_DSN."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Set the "
                    "dedicated DPL_GDP_POSTGRES_READER_DSN."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: Set the "
                    "dedicated DPL_GDP_POSTGRES_READER_DSN."
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": "Cannot validate the selected local Gold vintage or reader settings.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": "Cannot validate the selected local Gold vintage or reader settings.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": "Cannot validate the selected local Gold vintage or reader settings.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": "Cannot validate the selected local Gold vintage or reader settings.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": "Cannot validate the selected local Gold vintage or reader settings.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 1,
                "stderr": "Cannot validate the selected local Gold vintage or reader settings.\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: the following "
                    "arguments are required: --vintage-sha256, --sources, "
                    "--handoff-dir, --silver-receipt, --gold-receipt"
                ),
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Install the serving extra: poetry install --extras serving\n",
                "stdout": "",
            },
            {
                "log": "0 4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
                "status": 2,
                "stderr": "Install the serving extra: poetry install --extras serving\n",
                "stdout": "",
            },
        ],
        "serve": {
            "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
            "served": {
                "app": "FastAPI",
                "health": [
                    200,
                    {
                        "status": "ok",
                    },
                ],
                "settings": {
                    "host": "127.0.0.1",
                    "port": 8001,
                    "proxy_headers": False,
                },
                "vintages": [
                    200,
                    "d5b1707f68e479bfc037a9e85d74f693f3d40a0fd8f0f428361af0b8f128610c",
                ],
            },
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "serve_port": {
            "log": "49 37badee27ac30617c98ff35210eb868e00cbb843038fd7d95f97378a731449ae",
            "served": {
                "app": "FastAPI",
                "health": [
                    200,
                    {
                        "status": "ok",
                    },
                ],
                "settings": {
                    "host": "127.0.0.1",
                    "port": 8002,
                    "proxy_headers": False,
                },
                "vintages": [
                    200,
                    "d5b1707f68e479bfc037a9e85d74f693f3d40a0fd8f0f428361af0b8f128610c",
                ],
            },
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "serve_writer": {
            "log": "9 f510751241fc3e43b29278f5b3323769b4349ca527da3fcb15c0cddf3893be4c",
            "served": {
                "app": "FastAPI",
                "health": [
                    200,
                    {
                        "status": "ok",
                    },
                ],
                "settings": {
                    "host": "127.0.0.1",
                    "port": 8001,
                    "proxy_headers": False,
                },
                "vintages": [
                    503,
                    {
                        "detail": "Accepted GDP data is unavailable or invalid.",
                    },
                ],
            },
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
    },
    "statements": [
        (
            "COPY dpl_gdp_v1.country_economy_year (country_iso3, year, "
            "nominal_gdp_usd, gdp_ppp_intl_dollars, real_gdp_2015_usd, "
            "population, agriculture_pct_gdp, industry_pct_gdp, "
            "manufacturing_pct_gdp, services_pct_gdp, indicators_observed, "
            "indicators_explicit_null, indicators_absent, real_gdp_presence, "
            "population_presence, nominal_gdp_per_capita_usd, "
            "gdp_ppp_per_capita_intl_dollars, real_gdp_per_capita_2015_usd, "
            "nonmanufacturing_industry_pct_gdp, sector_sum_pct_gdp, "
            "unallocated_pct_gdp, hhi_three_broad_sectors, hhi_four_sectors, "
            "effective_three_sectors, effective_four_sectors, "
            "real_gdp_yoy_pct, real_gdp_per_capita_yoy_pct, vintage_sha256) "
            "FROM STDIN"
        ),
        (
            "COPY dpl_gdp_v1.country_wealth_year (country_iso3, year, "
            "real_wealth_pc_chained_2019_usd, produced_capital_pc, "
            "human_capital_pc, renewable_natural_capital_pc, "
            "nonrenewable_natural_capital_pc, foreign_assets_pc, "
            "foreign_liabilities_pc, wealth_presence, indicators_observed, "
            "indicators_explicit_null, indicators_absent, wealth_unit, "
            "real_gdp_per_capita_2015_usd, real_gdp_per_capita_yoy_pct, "
            "real_wealth_per_capita_yoy_pct, bulgaria_1996_baseline_flag, "
            "vintage_sha256) FROM STDIN"
        ),
        (
            "COPY dpl_gdp_v1.eurostat_concentration_year (level, geo, year, "
            "expected_sectors, partition_rows, observed_sectors, "
            "reported_total_gva, observed_sector_sum, residual_pct_total, "
            "complete_partition, hhi, effective_sectors, vintage_sha256) FROM STDIN"
        ),
        (
            "COPY dpl_gdp_v1.eurostat_sector_year (level, geo, year, sector, "
            "nominal_gva_million_eur, real_gva_clv2020_million_eur, "
            "nominal_presence, real_presence, nominal_flag, real_flag, "
            "total_nominal_gva_million_eur, partition_member, "
            "hours_thousand, hours_presence, hours_flag, gva_share_pct, "
            "real_gva_per_hour_eur, real_gva_yoy_pct, productivity_yoy_pct, "
            "vintage_sha256) FROM STDIN"
        ),
        "INSERT INTO dpl_gdp_v1.schema_contract VALUES (%s, %s)",
        (
            "INSERT INTO dpl_gdp_v1.vintages(vintage_sha256, identity, "
            "gold_receipt_sha256) VALUES (%s,%s,%s)"
        ),
        (
            "SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR "
            "rolreplication OR rolbypassrls), pg_has_role(current_user, %s, "
            "'USAGE'), pg_has_role(current_user, %s, 'MEMBER'), "
            "has_database_privilege(current_database(), 'CREATE'), "
            "has_schema_privilege('public', 'CREATE'), "
            "has_schema_privilege(%s, 'CREATE') FROM pg_catalog.pg_roles "
            "WHERE rolname=current_user"
        ),
        (
            "SELECT NOT (rolsuper OR rolcreatedb OR rolcreaterole OR "
            "rolreplication OR rolbypassrls), "
            "pg_has_role(current_user,%s,'USAGE'), "
            "has_schema_privilege(%s,'CREATE') FROM pg_catalog.pg_roles "
            "WHERE rolname=current_user"
        ),
        (
            "SELECT a.attname FROM pg_constraint c CROSS JOIN LATERAL "
            "unnest(c.conkey) WITH ORDINALITY AS k(num, ord) JOIN "
            "pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num "
            "WHERE c.conrelid=to_regclass(%s) AND c.contype='p' ORDER BY k.ord"
        ),
        (
            "SELECT a.attname, pg_catalog.format_type(a.atttypid, "
            "a.atttypmod), a.attnotnull FROM pg_catalog.pg_attribute a JOIN "
            "pg_catalog.pg_class c ON c.oid = a.attrelid WHERE a.attrelid = "
            "pg_catalog.to_regclass(%s) AND a.attnum > 0 AND NOT "
            "a.attisdropped AND c.relkind = 'r' AND c.relpersistence = 'p' "
            "AND NOT c.relrowsecurity ORDER BY a.attnum"
        ),
        (
            "SELECT count(*) FROM pg_constraint WHERE "
            "conrelid=to_regclass(%s) AND contype='f' AND "
            "confrelid=to_regclass(%s) AND convalidated"
        ),
        "SELECT count(*) FROM pg_trigger WHERE tgrelid=to_regclass(%s) AND NOT tgisinternal",
        (
            "SELECT country_iso3, year, nominal_gdp_usd, "
            "gdp_ppp_intl_dollars, real_gdp_2015_usd, population, "
            "agriculture_pct_gdp, industry_pct_gdp, manufacturing_pct_gdp, "
            "services_pct_gdp, indicators_observed, "
            "indicators_explicit_null, indicators_absent, real_gdp_presence, "
            "population_presence, nominal_gdp_per_capita_usd, "
            "gdp_ppp_per_capita_intl_dollars, real_gdp_per_capita_2015_usd, "
            "nonmanufacturing_industry_pct_gdp, sector_sum_pct_gdp, "
            "unallocated_pct_gdp, hhi_three_broad_sectors, hhi_four_sectors, "
            "effective_three_sectors, effective_four_sectors, "
            "real_gdp_yoy_pct, real_gdp_per_capita_yoy_pct, vintage_sha256 "
            "FROM dpl_gdp_v1.country_economy_year WHERE vintage_sha256=%s LIMIT %s"
        ),
        (
            "SELECT country_iso3, year, real_wealth_pc_chained_2019_usd, "
            "produced_capital_pc, human_capital_pc, "
            "renewable_natural_capital_pc, nonrenewable_natural_capital_pc, "
            "foreign_assets_pc, foreign_liabilities_pc, wealth_presence, "
            "indicators_observed, indicators_explicit_null, "
            "indicators_absent, wealth_unit, real_gdp_per_capita_2015_usd, "
            "real_gdp_per_capita_yoy_pct, real_wealth_per_capita_yoy_pct, "
            "bulgaria_1996_baseline_flag, vintage_sha256 FROM "
            "dpl_gdp_v1.country_wealth_year WHERE vintage_sha256=%s LIMIT %s"
        ),
        (
            "SELECT has_table_privilege(%s, 'SELECT'), "
            "has_table_privilege(%s, "
            "'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'), "
            "has_any_column_privilege(%s, 'INSERT,UPDATE,REFERENCES')"
        ),
        (
            "SELECT has_table_privilege(%s,%s,'SELECT'), "
            "has_table_privilege(%s,%s,'INSERT,UPDATE,DELETE,TRUNCATE'), "
            "has_table_privilege(%s,%s,'SELECT'), "
            "has_table_privilege(%s,%s,'INSERT'), "
            "has_table_privilege(%s,%s,'UPDATE,DELETE,TRUNCATE')"
        ),
        (
            "SELECT has_table_privilege(%s,'SELECT'), "
            "has_table_privilege(%s,'INSERT'), "
            "has_table_privilege(%s,'UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGE"
            "R'), has_any_column_privilege(%s,'UPDATE,REFERENCES')"
        ),
        "SELECT identity FROM dpl_gdp_v1.vintages WHERE vintage_sha256=%s",
        (
            "SELECT identity, gold_receipt_sha256, accepted_at FROM "
            "dpl_gdp_v1.vintages WHERE vintage_sha256=%s"
        ),
        (
            "SELECT level, geo, year, expected_sectors, partition_rows, "
            "observed_sectors, reported_total_gva, observed_sector_sum, "
            "residual_pct_total, complete_partition, hhi, effective_sectors, "
            "vintage_sha256 FROM dpl_gdp_v1.eurostat_concentration_year "
            "WHERE vintage_sha256=%s LIMIT %s"
        ),
        (
            "SELECT level, geo, year, sector, nominal_gva_million_eur, "
            "real_gva_clv2020_million_eur, nominal_presence, real_presence, "
            "nominal_flag, real_flag, total_nominal_gva_million_eur, "
            "partition_member, hours_thousand, hours_presence, hours_flag, "
            "gva_share_pct, real_gva_per_hour_eur, real_gva_yoy_pct, "
            "productivity_yoy_pct, vintage_sha256 FROM "
            "dpl_gdp_v1.eurostat_sector_year WHERE vintage_sha256=%s LIMIT %s"
        ),
        "SELECT pg_try_advisory_xact_lock(%s)",
        "SELECT to_regnamespace(%s)",
        "SELECT version, sha256 FROM dpl_gdp_v1.schema_contract ORDER BY version LIMIT 2",
        "SET LOCAL lock_timeout = '5000ms'",
        "SET LOCAL search_path = pg_catalog, public",
        "SET LOCAL statement_timeout = '60000ms'",
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ WRITE",
    ],
    "umbrella": {
        "commands": [
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID [--sources "
                    "SOURCES] [--handoff-dir HANDOFF_DIR] [--silver-receipt "
                    "SILVER_RECEIPT] [--silver-root SILVER_ROOT] [--gold-receipt "
                    "GOLD_RECEIPT] [--gold-root GOLD_ROOT] [--vintage-sha256 "
                    "VINTAGE_SHA256] {preview,init-schema,apply,verify} "
                    "example-command: error: Use an explicit local-* or neon-dev-* "
                    "target label."
                ),
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --target-id TARGET_ID "
                    "[--production] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "--vintage-sha256 VINTAGE_SHA256 --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] --gold-receipt GOLD_RECEIPT [--gold-root "
                    "GOLD_ROOT] [--port PORT] example-command: error: the following "
                    "arguments are required: --sources, --handoff-dir, "
                    "--silver-receipt, --gold-receipt"
                ),
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] [--sources SOURCES] [--handoff-dir "
                    "HANDOFF_DIR] [--work-root WORK_ROOT] [--backend {local,r2}] "
                    "[--object-root OBJECT_ROOT] [--r2-bucket R2_BUCKET] "
                    "[--r2-endpoint R2_ENDPOINT] [--prepared-receipt "
                    "PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256] "
                    "[--target-id TARGET_ID] [--db-host DB_HOST] [--db-name DB_NAME] "
                    "[--db-port DB_PORT] {plan,prepare,preview,init-schema,publish,ve"
                    "rify} example-command: error: Select the source inventory, "
                    "trusted handoffs and private work root."
                ),
                "stdout": "",
            },
            {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "bytes": 8518600,
                    "handoffs": {
                        "eurostat-services-energy-time": (
                            "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                        ),
                        "eurostat-services-relative-prices": (
                            "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                        ),
                        "world-bank-cwon-2024-gdp-resilience-2026-11-26": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "world-bank-wdi-gdp-resilience-2026-11-26": (
                            "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                        ),
                    },
                    "objects": 53,
                    "operation": "plan",
                    "storage": {
                        "backend": "local",
                        "object_root": "<scratch>/w/object-store",
                    },
                    "writes": False,
                },
            },
        ],
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results() -> Iterator[dict[str, Any]]:
    """The scenarios' results, in a short scratch directory (see P6-2's ``_layout``)."""
    modules = SimpleNamespace(
        gdp=gdp_scenarios,
        postgres=postgres,
        postgres_cli=postgres_cli,
        reader=reader,
        reader_api=reader_api,
        reader_cli=reader_cli,
        deploy=deploy,
        deploy_cli=deploy_cli,
        umbrella=umbrella,
        bronze=bronze,
        silver=silver,
        gold=gold,
        gold_cli=gold_cli,
        handoff=registry_handoff,
        fetch=registry_fetch,
        LocalBlobStore=LocalBlobStore,
    )
    with tempfile.TemporaryDirectory(prefix="gdp-") as scratch:
        yield scenarios(modules, Path(scratch))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
