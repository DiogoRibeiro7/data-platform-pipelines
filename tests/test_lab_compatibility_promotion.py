"""Byte-equality with data-platform-lab for the P6-7 modules: production promotion.

The reports and refusals of the ``neon-production`` and ``ons-pay-postgres`` commands are read by
the operators who promote reviewed vintages, and what the commands do is what those operators
review: the statements they send, the order in which they check the target, the reader, the
writer and the schema, the two publication attempts they derive from one attempt ID, and the rows
they add to the publication index. None of them may change when the lab starts importing these
modules from here. Every expected value below was computed by running the lab's own code at
``SOURCE_COMMIT`` (a ``git archive`` export, with DuckDB 2.0.1, pyarrow 26.0.1 and psycopg 3.3.9,
on Python 3.13), and frozen here. The scenario code is shared: it is the code that ran against
the lab. Clocks are fixed; PostgreSQL connections are recording stand-ins, never databases or
sockets; the checks of the dataset service, the GDP publisher and the ONS catalogue, the
publication command and the refresh are stand-ins that record what they were asked, since the
compatibility tests of the modules they come from cover them; Git checkouts are built with fixed
commits; and every input is a neutral example, with a fictional Neon host. Paths under the
scratch directory are given a neutral name, since they differ per run and per platform.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import importlib
import io
import json
import operator
import os
import re
import shutil
import subprocess
import uuid
from collections.abc import Callable, Iterator
from dataclasses import fields, is_dataclass
from datetime import UTC, date, datetime, timedelta, tzinfo
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Self

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.ons_pay import (
    catalog,
    curation,
    postgres_catalog,
    postgres_cli,
    publish_evidence,
    publish_plan,
    publish_reconcile,
    publish_sinks,
)
from data_platform_pipelines.promotion import neon
from data_platform_pipelines.serving import postgres_service

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# orchestration/neon_production.py and orchestration/ons_pay_postgres_cli.py at SOURCE_COMMIT.
# ``scenarios`` takes ``modules``, the modules it drives in the roles the lab's play (``neon`` and
# ``postgres_cli``, the commands; ``curation``, ``catalog``, ``publish_plan``, ``publish_sinks``,
# ``publish_reconcile`` and ``publish_evidence``, which prepare and publish the example vintage;
# ``postgres_catalog`` and ``postgres_service``, whose catalogue class and service check are
# replaced by stand-ins; and the ``LocalBlobStore`` class), and an empty scratch directory.

REGISTRY = "DiogoRibeiro7/data"
"""The public registry the ONS modules accept: its name is hashed into curation receipts."""
DATASET = "ons-gross-median-weekly-pay"
SOURCE_PATH = f"datasets/{DATASET}/raw/gross-median-weekly-pay.csv"
COMMIT_A = "a" * 40
COMMIT_TIME = 1767225600
"""2026-01-01T00:00:00Z: the author and committer time of every fixture commit."""
PAY = "Gross median weekly pay"
PAY_CSV = (
    "areacd,areanm,geography,indicator,period,observation,measure,unit,lci_95,uci_95,status,notes\n"
    f"A001,Area A,Local Authority District,{PAY},2022-04-01,100,Pounds,£,90,110,,\n"
    f"A001,Area A,Local Authority District,{PAY},2023-04-01,110,Pounds,£,100,120,,\n"
    f"A001,Area A,Local Authority District,{PAY},2024-04-01,,Pounds,£,,,x,\n"
    f"A001,Area A,Local Authority District,{PAY},2025-04-01,130,Pounds,£,120,140,,\n"
    f"B001,Area B,Local Authority District,{PAY},2022-04-01,200,Pounds,£,,,,\n"
    f"B001,Area B,Local Authority District,{PAY},2024-04-01,220.5,Pounds,£,,,,\n"
    f"R001,Region A,Region,{PAY},2023-04-01,500,Pounds,£,,,,\n"
)
START = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
"""The fixed clock's origin; its first reading is one second later."""
AT = START - timedelta(days=1)
"""When the example publication attempts start: attempt ``n`` ends ``n`` minutes later."""
HOST = "example.neon.tech"
"""A fictional direct Neon endpoint: the production target accepts only ``*.neon.tech`` hosts."""
DATABASE = "example_db"
TARGET_ARGUMENTS = ["--db-host", HOST, "--db-name", DATABASE]
READER_DSN = f"host={HOST} port=5432 dbname={DATABASE} user=example_reader sslmode=verify-full"
WRITER_DSN = READER_DSN.replace("example_reader", "example_writer")
ADMIN_DSN = READER_DSN.replace("example_reader", "example_admin")
SETTINGS = {
    "DPL_PRODUCTION_ADMIN_DSN": ADMIN_DSN,
    "DPL_PRODUCTION_READER_DSN": READER_DSN,
    "DPL_PRODUCTION_WRITER_DSN": WRITER_DSN,
}
"""The production connection settings: one dedicated login per role on the reviewed target."""
SERVICE_DSN = "postgresql://example.invalid/example_db"
"""What the workflow's connection settings resolve to; nothing connects to it."""
ATTEMPT = "6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d"
"""The operator's attempt ID: each table's publication attempt is a UUIDv5 under it."""
TARGET = "example-target"
IDENTITY = (True, True, False, False, False, False)
"""What the reader identity check reads for a least-privilege reader."""
PRIVILEGES = (True, False, False)
"""What each relation's reader privilege check reads for a least-privilege reader."""
WRITER_IDENTITY = (True, True, False, False)
"""What the writer identity check reads for a dedicated, non-elevated writer."""
TABLES = ("geography_year", "local_authority_yoy")
DRIFT = {"geography_year": ("areas_total", 99), "local_authority_yoy": ("weekly_pay_gbp", 1.0)}
"""A column of each table, and a value none of the example rows holds in it."""


def _digest(data: str | bytes) -> str:
    return hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data).hexdigest()


class _Clock(datetime):
    """Stands in for ``datetime`` in the modules under test: each reading is one second on."""

    ticks = 0

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        _Clock.ticks += 1
        return cls.fromtimestamp(START.timestamp() + _Clock.ticks, UTC)


class _Ids:
    """Stands in for ``uuid4``: identifiers 1, 2, 3 and so on."""

    calls = 0

    @staticmethod
    def uuid4() -> uuid.UUID:
        _Ids.calls += 1
        return uuid.UUID(int=_Ids.calls)


@contextlib.contextmanager
def _patched(target: Any, **values: Any) -> Iterator[None]:
    saved = {name: getattr(target, name) for name in values}
    for name, value in values.items():
        setattr(target, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(target, name, value)


@contextlib.contextmanager
def _fixed(modules: Any) -> Iterator[None]:
    """Fixed clocks and identifiers in the curation, from their start."""
    _Clock.ticks = _Ids.calls = 0
    with _patched(modules.curation, datetime=_Clock, uuid4=_Ids.uuid4):
        yield


class _Os:
    """The ``os`` module as a host whose ``os.name`` is ``name`` has it."""

    def __init__(self, name: str) -> None:
        self.name = name

    def __getattr__(self, attribute: str) -> Any:
        return getattr(os, attribute)


def _plain(value: Any) -> Any:
    """``value`` as JSON holds it: dataclasses as objects, tuples and sets as lists, paths as
    POSIX text, and other values JSON lacks as their type and text."""
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _plain(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    if isinstance(value, set | frozenset):
        return sorted((_plain(item) for item in value), key=partial(json.dumps, sort_keys=True))
    if isinstance(value, Path):
        return value.as_posix()
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, datetime):
        return f"datetime: {value.isoformat()}"
    if isinstance(value, date):
        return f"date: {value.isoformat()}"
    return f"{type(value).__name__}: {value}"


class _Neutral:
    """Gives the scratch directory a neutral name: paths under it become ``<scratch>/...`` with
    ``/`` separators, also where JSON escapes them."""

    def __init__(self, scratch: Path) -> None:
        root = scratch.resolve()
        texts = {str(root), str(scratch), root.as_posix(), scratch.as_posix()}
        self.prefixes = [(text, "<scratch>") for text in sorted(texts, key=len, reverse=True)]

    def text(self, text: str) -> str:
        for prefix, name in self.prefixes:
            text = text.replace(json.dumps(prefix)[1:-1], name).replace(prefix, name)
        return re.sub(
            r"<scratch>[^\"\s]*",
            lambda match: match.group().replace("\\\\", "/").replace("\\", "/"),
            text.replace("\r\n", "\n"),
        )

    def value(self, value: Any) -> Any:
        """A JSON value with every text in it given the neutral name."""
        return json.loads(self.text(json.dumps(_plain(value), ensure_ascii=False)))


def _outcome(function: Callable[[], Any]) -> Any:
    """What ``function()`` returned, as JSON holds it, or the class and message of what it
    raised."""
    try:
        return _plain(function())
    except Exception as error:
        return f"{type(error).__name__}: {error}"


def _captured(function: Callable[[], Any], neutral: _Neutral) -> dict[str, Any]:
    """The exit status, stdout and the last line of stderr of ``function()``."""
    out, err = io.StringIO(), io.StringIO()
    status: Any = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            function()
        except SystemExit as stop:
            status = stop.code
    lines = err.getvalue().strip().splitlines()
    return {
        "status": status,
        "stdout": neutral.text(out.getvalue()),
        "stderr": neutral.text(lines[-1]) if lines else "",
    }


def _detail(detail: Any) -> Any:
    """A call's ``detail`` as JSON holds it; one whose JSON is longer than 100 characters (a
    statement) as the SHA-256 of that JSON."""
    plain = _plain(detail)
    text = json.dumps(plain, sort_keys=True, ensure_ascii=False)
    return plain if len(text) <= 100 else f"sha256:{_digest(text)}"


def _git(root: Path, *args: str, stdin: bytes | None = None) -> str:
    command = ["git", "-C", str(root), *args]
    result = subprocess.run(command, input=stdin, capture_output=True, check=True)
    return result.stdout.decode("utf-8").strip()


def _checkout(root: Path, files: dict[str, bytes], message: str) -> str:
    """A Git checkout of ``files`` whose HEAD is one commit with a fixed identity and time.

    The commit object is written directly, so its SHA depends on nothing but these inputs.
    """
    root.mkdir(parents=True)
    _git(root, "init", "-q")
    _git(root, "config", "core.autocrlf", "false")
    for name, payload in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    _git(root, "add", "--", *files)
    tree = _git(root, "write-tree")
    identity = f"Example <example@example.org> {COMMIT_TIME} +0000"
    body = f"tree {tree}\nauthor {identity}\ncommitter {identity}\n\n{message}\n"
    commit = _git(root, "hash-object", "-t", "commit", "-w", "--stdin", stdin=body.encode())
    _git(root, "update-ref", "HEAD", commit)
    return commit


def _handoff(scratch: Path) -> SimpleNamespace:
    """A pinned checkout of the example CSV and its registry handoff: the handoff's path, the
    checkout's root, its commit and the CSV's SHA-256."""
    payload = PAY_CSV.encode("utf-8-sig")
    root = scratch / "registry"
    commit = _checkout(root, {SOURCE_PATH: payload}, "Example ONS pay")
    sha256 = _digest(payload)
    manifest = {
        "manifest_version": 1,
        "dataset_id": DATASET,
        "title": "Example gross median weekly pay",
        "lifecycle_status": "active",
        "registry": {"repository": REGISTRY, "commit": commit},
        "source": {
            "publisher": "Example publisher",
            "url": "https://example.org/weekly-pay",
            "snapshot": "example",
            "retrieved_at": "2026-10-20",
        },
        "license": {
            "name": "CC0-1.0",
            "url": "https://creativecommons.org/publicdomain/zero/1.0/",
            "redistribution": "allowed",
        },
        "citation": "Example publisher, Example weekly pay (2026)",
        "local_bytes_verified": True,
        "objects": [
            {
                "source_path": SOURCE_PATH,
                "source_uri": f"https://raw.githubusercontent.com/{REGISTRY}/{commit}/{SOURCE_PATH}",
                "sha256": sha256,
                "role": "raw",
                "format": "csv",
                "storage_key": f"canonical/{DATASET}/{sha256}/raw/gross-median-weekly-pay.csv",
                "size_bytes": len(payload),
            }
        ],
    }
    path = scratch / "handoff.json"
    path.write_bytes(json.dumps(manifest, indent=2).encode("utf-8"))
    return SimpleNamespace(path=path, root=root, commit=commit, sha256=sha256)


def _curated(modules: Any, root: Path, store: Any, commit: str = COMMIT_A) -> tuple[Any, Path]:
    """Curate the example CSV, as ingested from the registry at ``commit`` into ``store``, into
    ``root``, as the lab's tests do; return the vintage's key and the ingestion receipt."""
    payload = PAY_CSV.encode("utf-8-sig")
    sha256 = _digest(payload)
    storage_key = f"canonical/{DATASET}/{sha256}/raw/gross-median-weekly-pay.csv"
    store.put_bytes(storage_key, payload)
    receipt = {
        "pipeline_name": "registry_handoff_ingestion",
        "status": "success",
        "manifest_version": 1,
        "dataset_id": DATASET,
        "run_id": f"ingestion-{commit[:8]}",
        "manifest_sha256": "1" * 64,
        "registry": {"repository": REGISTRY, "commit": commit},
        "objects": [
            {
                "role": "raw",
                "status": "published",
                "source_path": SOURCE_PATH,
                "source_uri": (
                    f"https://raw.githubusercontent.com/{REGISTRY}/{commit}/{SOURCE_PATH}"
                ),
                "sha256": sha256,
                "format": "csv",
                "storage_key": storage_key,
                "size_bytes": len(payload),
            }
        ],
        "source": {
            "publisher": "Office for National Statistics",
            "url": "https://example.org/ons",
            "snapshot": "synthetic-test",
            "retrieved_at": "2026-10-31",
        },
        "citation": "ONS, Synthetic gross median weekly pay",
        "license_name": "Open Government Licence v3.0",
        "license_url": "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
    }
    path = root.parent / f"ingestion-{commit}.json"
    path.write_bytes(json.dumps(receipt).encode("utf-8"))
    modules.curation.curate_ons_pay(input_receipt=path, store=store, output_root=root)
    return modules.catalog.VintageKey(1, commit, sha256), path


class _Sink:
    """A stand-in for the writer's psycopg connection, and its cursor, that keeps the rows a
    committed upsert wrote, by record ID, as the columns the upsert names."""

    autocommit = False

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.pending: dict[str, dict[str, Any]] = {}

    def execute(self, query: str, params: Any = None) -> None:
        return None

    def cursor(self) -> _Sink:
        return self

    def executemany(self, query: str, params_seq: Any) -> None:
        names = re.search(r"\(([^)]*)\)", query)
        assert names is not None
        for values in params_seq:
            row = dict(zip(names[1].split(", "), values, strict=True))
            self.pending[str(row["record_id"])] = row

    def close(self) -> None:
        return None

    def commit(self) -> None:
        self.rows.update(self.pending)
        self.pending.clear()

    def rollback(self) -> None:
        self.pending.clear()


class _Rows:
    """What a stand-in connection's ``execute`` returns."""

    def __init__(self, rows: list[Any]) -> None:
        self.rows = rows

    def fetchone(self) -> Any:
        return self.rows[0] if self.rows else None

    def fetchall(self) -> list[Any]:
        return list(self.rows)

    def close(self) -> None:
        return None


_OPERATORS: dict[str, Callable[[Any, Any], bool]] = {
    "=": operator.eq,
    ">=": operator.ge,
    "<=": operator.le,
}


class _Database:
    """A recording stand-in for a psycopg connection to the example production target.

    It answers the reader's and the writer's identity and privilege checks as a dedicated
    least-privilege login of each kind would, unless ``answers`` holds another row for a check
    (``reader``, ``identity``, ``permissions <relation>``, ``updates <relation>``, ``migrations``,
    ``present``, ``count`` or ``indexed``); counts an ONS table by its rows in ``tables`` (rows by
    table and record ID) and any other relation by the length of its name; serves the SELECTs a
    reconciliation makes from ``tables``; and records every call in ``calls``, under ``name``,
    statements longer than 100 characters as their SHA-256. Its ``info`` names ``host``.
    """

    autocommit = False

    def __init__(
        self,
        name: str,
        calls: list[Any],
        *,
        tables: dict[str, dict[str, dict[str, Any]]] | None = None,
        answers: dict[str, Any] | None = None,
        host: str = HOST,
    ) -> None:
        self.name, self.calls = name, calls
        self.tables = tables if tables is not None else {table: {} for table in TABLES}
        self.answers = answers or {}
        self.info = SimpleNamespace(host=host, dbname=DATABASE, port=5432, transaction_status=0)

    def record(self, *call: Any) -> None:
        self.calls.append([self.name, *call])

    def __enter__(self) -> _Database:
        self.record("enter")
        return self

    def __exit__(self, *exc: object) -> None:
        self.record("exit")

    def commit(self) -> None:
        self.record("commit")

    def rollback(self) -> None:
        self.record("rollback")

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def _row(self, key: str, default: Any) -> _Rows:
        return _Rows([self.answers.get(key, default)])

    def execute(self, query: str, params: Any = None) -> _Rows:
        self.record("execute", _detail(query), _plain(params))
        if query.startswith(("SET ", "LOCK TABLE ", "INSERT INTO ", "SELECT pg_catalog.set_")):
            return _Rows([])
        if "FROM pg_catalog.pg_roles WHERE rolname=current_user" in query:
            return self._row("identity", WRITER_IDENTITY)
        if "FROM pg_catalog.pg_roles WHERE rolname = current_user" in query:
            return self._row("reader", IDENTITY)
        if query.startswith("SELECT has_table_privilege(%s,'SELECT')"):
            relation = params[0]
            least = (
                True,
                relation != "dpl_curated.schema_migrations",
                relation.startswith("public."),
                False,
                False,
            )
            return self._row(f"permissions {relation}", least)
        if query.startswith("SELECT has_any_column_privilege(%s,'UPDATE')"):
            relation = params[0]
            return self._row(f"updates {relation}", (relation.startswith("public."),))
        if query.startswith("SELECT has_any_column_privilege('dpl_curated.schema_migrations'"):
            return self._row("migrations", (False,))
        if query.startswith("SELECT has_table_privilege(%s, 'SELECT')"):
            return _Rows([PRIVILEGES])
        if query.startswith("SELECT count(*) FROM unnest("):
            return self._row("present", (len(params[0]),))
        if query.startswith("SELECT count(*) FROM dpl_curated.publications WHERE "):
            return self._row("indexed", (1,))
        counted = re.fullmatch(r"SELECT count\(\*\) FROM ([\w.]+)", query)
        if counted is not None:
            table = counted[1].removeprefix("public.ons_pay_")
            rows = len(self.tables[table]) if table in self.tables else len(counted[1])
            return self._row("count", (rows,))
        match = re.fullmatch(
            r"SELECT (.+?) FROM (?:public\.)?ons_pay_(\w+) WHERE (.+?)"
            r"(?: ORDER BY (.+?) LIMIT %s( OFFSET %s)?)?",
            query,
        )
        assert match is not None, query
        columns, table, where, order, offset = match.groups()
        values = list(params)
        selected = list(self.tables[table].values())
        for predicate in where.split(" AND "):
            name, symbol, _ = predicate.split(" ")
            value = values.pop(0)
            selected = [row for row in selected if _OPERATORS[symbol](row[name], value)]
        if order is None:
            return _Rows([(len(selected),)])
        selected.sort(key=lambda row: tuple(row[name] for name in order.split(", ")))
        start = values[1] if offset else 0
        names = columns.split(", ")
        return _Rows([tuple(row[name] for name in names) for row in selected][start:][: values[0]])


class _Cursor:
    """A ``_Database`` cursor: it runs its statements on the database."""

    def __init__(self, database: _Database) -> None:
        self.database = database
        self.rows = _Rows([])

    def __enter__(self) -> _Cursor:
        self.database.record("cursor")
        return self

    def __exit__(self, *exc: object) -> None:
        self.database.record("cursor closed")

    def execute(self, query: str, params: Any = None) -> None:
        self.rows = self.database.execute(query, params)

    def fetchone(self) -> Any:
        return self.rows.fetchone()


@contextlib.contextmanager
def _connected(calls: list[Any], databases: dict[str, _Database]) -> Iterator[None]:
    """``psycopg.connect`` opens the database ``databases`` holds for an address, and records in
    ``calls`` each address and the options it was given."""
    psycopg = importlib.import_module("psycopg")

    def connect(address: str, **options: Any) -> _Database:
        calls.append(["connect", address, _plain(options)])
        return databases[address]

    with _patched(psycopg, connect=connect):
        yield


def _service(statuses: list[str]) -> Callable[..., dict[str, Any]]:
    """Stands in for the dataset service's ``verify_service``: records on the connection the
    tables it was asked to check, and reports the next of ``statuses``."""

    def verify_service(connection: _Database, *, tables: dict[str, Any]) -> dict[str, Any]:
        connection.record("verify_service", sorted(tables))
        return {"status": statuses.pop(0), "service": "example report"}

    return verify_service


def _check(name: str) -> Callable[[_Database], None]:
    """Stands in for the check ``name`` of a connection: records it on the connection."""

    def check(connection: _Database) -> None:
        connection.record(name)

    return check


def _catalog(calls: list[Any]) -> type:
    """Stands in for the ONS PostgreSQL catalogue class: records in ``calls`` how it was built
    and what it verified, and reports that vintage verified."""

    class Catalog:
        def __init__(self, data_root: Path, *, dsn: str, target_id: str) -> None:
            calls.append(["PostgresCatalog", _plain(data_root), dsn, target_id])
            self.target_id = target_id

        def verify_vintage(self, key: Any) -> dict[str, Any]:
            calls.append(["verify_vintage", _plain(key)])
            return {"status": "verified", "target_id": self.target_id, "vintage": _plain(key)}

    return Catalog


class _Publications:
    """Stands in for the publication command's ``run_publication``, and records in ``calls``
    the arguments of each run and the connection it was lent.

    A run whose mode (``preview`` or ``apply``) and table ``codes`` names fails with that exit
    code. Otherwise a preview reports itself, and an applied run publishes the table's plan to a
    stand-in sink, reconciles it, writes accepted evidence for the attempt to the archive, as the
    command's ``--record-evidence`` does, and adds the rows it published to ``database``; with
    ``drift``, it then changes one of them.
    """

    def __init__(
        self,
        modules: Any,
        calls: list[Any],
        database: _Database,
        *,
        codes: dict[str, int] | None = None,
        drift: bool = False,
    ) -> None:
        self.modules, self.calls, self.database = modules, calls, database
        self.codes, self.drift = codes or {}, drift
        self.attempts = 0

    def __call__(
        self, argv: list[str], *, postgres_connection: Any = None
    ) -> tuple[int, dict[str, Any]]:
        self.calls.append(
            ["run_publication", list(argv), getattr(postgres_connection, "name", None)]
        )
        flags = [item for item in argv if item in ("--apply", "--record-evidence")]
        pairs = iter(item for item in argv if item not in flags)
        values = dict(zip(pairs, pairs, strict=True))
        table = values["--table"]
        mode = "apply" if "--apply" in flags else "preview"
        code = self.codes.get(f"{mode} {table}", 0)
        if code:
            return code, {"status": "failed", "mode": mode, "table": table}
        if mode == "preview":
            return 0, {"status": "previewed", "table": table}
        root = Path(values["--data-root"])
        key = self.modules.catalog.VintageKey(
            int(values["--model-version"]), values["--registry-commit"], values["--source-sha256"]
        )
        plan = self.modules.publish_plan.plan_ons_pay_publishing(
            data_root=root, vintage=key, table=table, shape="relational"
        )
        sink = _Sink()
        receipt = self.modules.publish_sinks.publish_postgres(plan, sink)
        observed = _Database("sink", [], tables={table: sink.rows})
        report = self.modules.publish_reconcile.reconcile_postgres(plan, observed)
        self.attempts += 1
        ended = AT + timedelta(minutes=self.attempts)
        evidence = self.modules.publish_evidence._build(
            plan,
            sink="postgresql",
            attempt_id=values["--attempt-id"],
            started_at=ended - timedelta(seconds=30),
            ended_at=ended,
            receipt=receipt,
            report=report,
            failure_code=None,
            target_id=values["--target-id"],
        )
        directory = root / "manifests" / "ons_pay_publication"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"{evidence.record_sha256}.json").write_bytes(evidence.payload)
        self.database.tables[table].update(copy.deepcopy(sink.rows))
        if self.drift:
            column, value = DRIFT[table]
            self.database.tables[table][min(self.database.tables[table])][column] = value
        return 0, {"status": "published", "table": table, "evidence": evidence.record_sha256}


def _gdp_publisher(calls: list[Any], items: list[Any], tables: Any) -> dict[str, Any]:
    """Stand-ins for the GDP publisher's selection, loading and deployment, which record in
    ``calls`` what they were asked: the selected preparation's evidence names ``tables``, loading
    returns ``items``, and a deployment reports itself."""

    def selected_publication(inputs: Any, prepared: Path, vintage: str) -> Any:
        calls.append(["selected_publication", _plain(inputs), _plain(prepared), vintage])
        return SimpleNamespace(vintage=vintage), {"tables": tables}

    def load_gold(plan: Any) -> list[Any]:
        calls.append(["load_gold", plan.vintage])
        return items

    def deploy_database(
        inputs: Any,
        prepared: Path,
        vintage: str,
        target: Any,
        environ: dict[str, str],
        *,
        verify_only: bool,
    ) -> dict[str, Any]:
        calls.append(
            [
                "deploy_database",
                _plain(inputs),
                _plain(prepared),
                vintage,
                _plain(target),
                sorted(environ),
                verify_only,
            ]
        )
        return {"status": "verified" if verify_only else "published", "vintage": vintage}

    return {
        "selected_publication": selected_publication,
        "load_gold": load_gold,
        "deploy_database": deploy_database,
    }


def _workflow_inputs(modules: Any, calls: list[Any], commit: str) -> dict[str, Any]:
    """Stand-ins for the workflow's connection settings and refresh, which record in ``calls``
    what they were given: the settings resolve to ``SERVICE_DSN`` without reading any file, and
    the refresh curates the example CSV, as ingested from the registry at ``commit``."""

    def _postgres_address(environ: Any, env_file: Path | None) -> str:
        calls.append(["_postgres_address", _plain(env_file)])
        return SERVICE_DSN

    def refresh_ons_pay(*, sources: list[Any], store: Any, output_root: Path) -> Any:
        calls.append(
            ["refresh_ons_pay", _plain(sources), type(store).__name__, _plain(output_root)]
        )
        _, receipt = _curated(modules, output_root, store, commit)
        return SimpleNamespace(receipt_path=receipt)

    return {"_postgres_address": _postgres_address, "refresh_ons_pay": refresh_ons_pay}


def _published_rows(modules: Any, root: Path, key: Any) -> dict[str, dict[str, dict[str, Any]]]:
    """The rows an upsert of each table of the vintage ``key`` under ``root`` writes."""
    rows: dict[str, dict[str, dict[str, Any]]] = {}
    for table in TABLES:
        plan = modules.publish_plan.plan_ons_pay_publishing(
            data_root=root, vintage=key, table=table, shape="relational"
        )
        sink = _Sink()
        modules.publish_sinks.publish_postgres(plan, sink)
        rows[table] = sink.rows
    return rows


def plan_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The inert plan, and what the command refuses before it reads settings or connects."""
    neutral = _Neutral(scratch)
    calls: list[Any] = []

    def run(*argv: str, settings: dict[str, str] | None = None) -> dict[str, Any]:
        environ = dict(settings or {})
        return _captured(partial(modules.neon.main, list(argv), environ=environ), neutral)

    pins = ["--registry-commit", COMMIT_A, "--source-sha256", "1" * 64]
    gdp = ["--sources", str(scratch / "sources"), "--handoff-dir", str(scratch / "handoff")]
    with _connected(calls, {}):
        results: dict[str, Any] = {
            "plan": run("plan", *TARGET_ARGUMENTS),
            "plan_with_settings": run("plan", *TARGET_ARGUMENTS, settings=SETTINGS),
            "refusals": {
                "init_unconfirmed": run("init-schema", *TARGET_ARGUMENTS),
                "publish_gdp_other_host": run(
                    "publish-gdp", *TARGET_ARGUMENTS, "--confirm-host", "other.neon.tech"
                ),
                "publish_ons_unconfirmed": run(
                    "publish-ons", *TARGET_ARGUMENTS, "--attempt-id", ATTEMPT
                ),
                "plan_confirmed": run("plan", *TARGET_ARGUMENTS, "--confirm-host", HOST),
                "status_confirmed": run("status", *TARGET_ARGUMENTS, "--confirm-host", HOST),
                "verify_ons_confirmed": run(
                    "verify-ons", *TARGET_ARGUMENTS, "--confirm-host", HOST
                ),
                "no_database": run("plan", "--db-host", HOST),
                "abbreviated_host": run("plan", "--db-h", HOST, "--db-name", DATABASE),
                "preview_gdp_partial": run("preview-gdp", *TARGET_ARGUMENTS, *gdp),
                "publish_gdp_none": run("publish-gdp", *TARGET_ARGUMENTS, "--confirm-host", HOST),
                "preview_ons_no_root": run("preview-ons", *TARGET_ARGUMENTS, *pins),
                "preview_ons_no_commit": run(
                    "preview-ons", *TARGET_ARGUMENTS, "--data-root", str(scratch), *pins[2:]
                ),
                "preview_ons_no_source": run(
                    "preview-ons", *TARGET_ARGUMENTS, "--data-root", str(scratch), *pins[:2]
                ),
            },
            "targets": {
                name: run("plan", "--db-host", host, "--db-name", database)
                for name, host, database in (
                    ("pooler", "example-pooler.neon.tech", DATABASE),
                    ("not_neon", "example.invalid", DATABASE),
                    ("neon_prefix", "example.neon.tech.example.org", DATABASE),
                    ("uppercase", "Example.neon.tech", DATABASE),
                    ("loopback", "127.0.0.1", DATABASE),
                    ("database_space", HOST, "example db"),
                    ("database_long", HOST, "d" * 64),
                    ("database_longest", HOST, "d" * 63),
                )
            },
        }
    results["connections"] = calls
    return results


def status_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The read-only status: the reader's checks, the counts and what is not ready."""
    neutral = _Neutral(scratch)
    pooled = READER_DSN.replace(HOST, "example-pooler.neon.tech")
    counted: dict[str, dict[str, dict[str, Any]]] = {
        "geography_year": {"1": {}, "2": {}},
        "local_authority_yoy": {"3": {}},
    }
    cases: dict[str, tuple[dict[str, str], list[str], dict[str, Any], str]] = {
        "ready": (SETTINGS, ["ready"], {}, HOST),
        "ons_not_ready": (SETTINGS, ["not_ready"], {}, HOST),
        "gdp_absent": (SETTINGS, ["ready"], {"present": (5,)}, HOST),
        "neither": (SETTINGS, ["not_ready"], {"present": (0,)}, HOST),
        "other_endpoint": (SETTINGS, ["ready"], {}, "other.neon.tech"),
        "no_settings": ({}, ["ready"], {}, HOST),
        "development_settings": ({"DPL_GDP_POSTGRES_READER_DSN": READER_DSN}, [], {}, HOST),
        "pooled_settings": ({"DPL_PRODUCTION_READER_DSN": pooled}, [], {}, HOST),
        "elevated_reader": (SETTINGS, ["ready"], {"reader": (False, *IDENTITY[1:])}, HOST),
        "count_not_integer": (SETTINGS, ["ready"], {"count": ("7",)}, HOST),
        "no_count": (SETTINGS, ["not_ready"], {"count": None}, HOST),
    }
    results: dict[str, Any] = {}
    for name, (settings, statuses, answers, host) in cases.items():
        calls: list[Any] = []
        database = _Database(
            "reader", calls, tables=copy.deepcopy(counted), answers=answers, host=host
        )
        with (
            _connected(calls, {READER_DSN: database, pooled: database}),
            _patched(
                modules.neon,
                verify_service=_service(statuses),
                require_reader=_check("require_reader"),
                verify_schema=_check("verify_schema"),
            ),
        ):
            outcome = _captured(
                partial(modules.neon.main, ["status", *TARGET_ARGUMENTS], environ=settings),
                neutral,
            )
        results[name] = {**outcome, "calls": calls}
    return results


def init_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The explicit schema initialisation, with the two schema contracts as stand-ins."""
    neutral = _Neutral(scratch)
    results: dict[str, Any] = {}
    for name, settings, host in (
        ("initialized", SETTINGS, HOST),
        ("no_settings", {"DPL_PRODUCTION_READER_DSN": READER_DSN}, HOST),
        ("other_endpoint", SETTINGS, "other.neon.tech"),
    ):
        calls: list[Any] = []
        database = _Database("admin", calls, host=host)

        def migrations(connection: _Database, *, tables: dict[str, Any]) -> dict[str, Any]:
            connection.record("apply_migrations", sorted(tables))
            return {"status": "migrated", "applied": [1]}

        def schema(connection: _Database) -> dict[str, Any]:
            connection.record("initialize_schema")
            return {"status": "initialized", "schema": "example"}

        with (
            _connected(calls, {ADMIN_DSN: database}),
            _patched(modules.neon, apply_migrations=migrations, initialize_schema=schema),
        ):
            argv = ["init-schema", *TARGET_ARGUMENTS, "--confirm-host", HOST]
            outcome = _captured(partial(modules.neon.main, argv, environ=settings), neutral)
        results[name] = {**outcome, "calls": calls}
    return results


def gdp_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The GDP stages, with the GDP publisher's selection, loading and deployment as stand-ins:
    what the command asks of them and what it makes of their answers."""
    neutral = _Neutral(scratch)
    vintage = "2" * 64
    arguments = [
        *TARGET_ARGUMENTS,
        "--sources",
        str(scratch / "sources"),
        "--handoff-dir",
        str(scratch / "handoff"),
        "--work-root",
        str(scratch / "work"),
        "--prepared-receipt",
        str(scratch / "prepared.json"),
        "--vintage-sha256",
        vintage,
    ]
    items = [
        SimpleNamespace(
            artifact=SimpleNamespace(
                spec=SimpleNamespace(name=name), sha256=_digest(f"parquet {name}")
            ),
            rows=[{}] * rows,
            content_sha256=_digest(f"content {name}"),
        )
        for name, rows in (("country_economy_year", 3), ("eurostat_sector_year", 2))
    ]
    evidence = {
        item.artifact.spec.name: {
            "rows": len(item.rows),
            "parquet_sha256": item.artifact.sha256,
            "content_sha256": item.content_sha256,
        }
        for item in items
    }
    changed = copy.deepcopy(evidence)
    changed["eurostat_sector_year"]["rows"] = 3
    results: dict[str, Any] = {}
    for name, operation, tables in (
        ("preview", ["preview-gdp"], evidence),
        ("preview_changed", ["preview-gdp"], changed),
        ("publish", ["publish-gdp", "--confirm-host", HOST], evidence),
        ("verify", ["verify-gdp"], evidence),
    ):
        calls: list[Any] = []
        with _patched(modules.neon, **_gdp_publisher(calls, items, tables)):
            argv = [*operation, *arguments]
            outcome = _captured(partial(modules.neon.main, argv, environ=SETTINGS), neutral)
        results[name] = {**outcome, "calls": neutral.value(calls)}
    return results


def ons_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The ONS preview of existing curated artefacts, and the reader's verification, with the
    catalogue as a stand-in."""
    neutral = _Neutral(scratch)
    root = scratch / "curated"
    key, _ = _curated(modules, root, modules.LocalBlobStore(scratch / "objects"))
    pins = ["--registry-commit", key.registry_commit, "--source-sha256", key.source_sha256]
    selection = [*TARGET_ARGUMENTS, "--data-root", str(root), *pins]
    unknown = [*selection[:-1], "3" * 64]
    results: dict[str, Any] = {}
    for name, argv, settings in (
        ("preview", ["preview-ons", *selection], {}),
        ("preview_unknown_vintage", ["preview-ons", *unknown], {}),
        ("verify", ["verify-ons", *selection], SETTINGS),
        ("verify_no_settings", ["verify-ons", *selection], {}),
        ("publish_no_attempt", ["publish-ons", *selection, "--confirm-host", HOST], SETTINGS),
    ):
        calls: list[Any] = []
        with (
            _connected(calls, {}),
            _patched(modules.postgres_catalog, PostgresCatalog=_catalog(calls)),
        ):
            outcome = _captured(partial(modules.neon.main, argv, environ=settings), neutral)
        results[name] = {**outcome, "calls": neutral.value(calls)}
    return results


def writer_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The production ONS writer check: what it reads, and what it refuses."""
    geography = "public.ons_pay_geography_year"
    cases: dict[str, dict[str, Any]] = {
        "least_privilege": {},
        "no_role": {"identity": None},
        "elevated": {"identity": (False, True, False, False)},
        "not_a_writer": {"identity": (True, False, False, False)},
        "creates_in_database": {"identity": (True, True, True, False)},
        "creates_in_schema": {"identity": (True, True, False, True)},
        "cannot_read": {f"permissions {geography}": (False, True, True, False, False)},
        "cannot_update": {f"permissions {geography}": (True, True, False, False, False)},
        "deletes": {
            "permissions public.ons_pay_local_authority_yoy": (True, True, True, True, False)
        },
        "references": {f"permissions {geography}": (True, True, True, False, True)},
        "updates_publications": {
            "permissions dpl_curated.publications": (True, True, True, False, False)
        },
        "inserts_migrations": {
            "permissions dpl_curated.schema_migrations": (True, True, False, False, False)
        },
        "updates_publication_columns": {"updates dpl_curated.publications": (True,)},
        "updates_migration_columns": {"updates dpl_curated.schema_migrations": (True,)},
        "no_table_column_updates": {f"updates {geography}": (False,)},
        "inserts_migration_columns": {"migrations": (True,)},
    }
    results: dict[str, Any] = {}
    for name, answers in cases.items():
        calls: list[Any] = []
        database = _Database("writer", calls, answers=answers)
        outcome = _outcome(partial(modules.neon._require_ons_writer, database))
        results[name] = {"outcome": outcome, "calls": calls}
    return results


def publish_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The production ONS publication: its checks, the two attempts it derives from the
    operator's attempt ID, the publications it runs, the index rows it adds, and its refusals."""
    neutral = _Neutral(scratch)
    root = scratch / "curated"
    key, _ = _curated(modules, root, modules.LocalBlobStore(scratch / "objects"))
    archive = root / "manifests" / "ons_pay_publication"
    published = _published_rows(modules, root, key)
    drifted = copy.deepcopy(published)
    column, value = DRIFT["geography_year"]
    drifted["geography_year"][min(drifted["geography_year"])][column] = value
    selection = [
        *TARGET_ARGUMENTS,
        "--confirm-host",
        HOST,
        "--data-root",
        str(root),
        "--registry-commit",
        key.registry_commit,
        "--source-sha256",
        key.source_sha256,
    ]
    same = dict(SETTINGS, DPL_PRODUCTION_WRITER_DSN=READER_DSN)
    cases: dict[str, dict[str, Any]] = {
        "published": {},
        "published_again": {"tables": published},
        "not_posix": {"os": "nt"},
        "attempt_not_canonical": {"attempt": ATTEMPT.upper()},
        "one_login": {"settings": same},
        "reader_not_ready": {"statuses": ["not_ready"]},
        "reader_elevated": {"reader": {"reader": (True, True, True, False, False, False)}},
        "writer_not_ready": {"statuses": ["ready", "not_ready"]},
        "writer_elevated": {"writer": {"identity": (False, True, False, False)}},
        "writer_other_endpoint": {"host": "other.neon.tech"},
        "drifted": {"tables": drifted},
        "publication_failed": {"codes": {"apply local_authority_yoy": 1}},
        "index_conflict": {"writer": {"indexed": (0,)}},
        "index_drifted": {"drift": True},
    }
    results: dict[str, Any] = {}
    for name, case in cases.items():
        shutil.rmtree(archive, ignore_errors=True)
        calls: list[Any] = []
        reader = _Database("reader", calls, answers=case.get("reader"))
        writer = _Database(
            "writer",
            calls,
            tables=copy.deepcopy(case.get("tables", {table: {} for table in TABLES})),
            answers=case.get("writer"),
            host=case.get("host", HOST),
        )
        publications = _Publications(
            modules, calls, writer, codes=case.get("codes"), drift=case.get("drift", False)
        )
        argv = ["publish-ons", *selection, "--attempt-id", case.get("attempt", ATTEMPT)]
        settings = case.get("settings", SETTINGS)
        with (
            _connected(calls, {READER_DSN: reader, WRITER_DSN: writer}),
            _patched(
                modules.neon,
                os=_Os(case.get("os", "posix")),
                verify_service=_service(list(case.get("statuses", ["ready", "ready"]))),
                run_publication=publications,
            ),
            _patched(modules.postgres_catalog, PostgresCatalog=_catalog(calls)),
        ):
            outcome = _captured(partial(modules.neon.main, argv, environ=settings), neutral)
        evidence = sorted(path.name for path in archive.glob("*.json"))
        results[name] = {**outcome, "calls": neutral.value(calls), "evidence": evidence}
    return results


def workflow_preview_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The ONS PostgreSQL workflow's preview, from a checkout and over HTTPS, and what its
    preflight refuses, with nothing read but the handoff and the checkout."""
    neutral = _Neutral(scratch)
    handoff = _handoff(scratch)
    checkout = [
        "--handoff",
        str(handoff.path),
        "--registry-root",
        str(handoff.root),
        "--registry-commit",
        handoff.commit,
        "--dataset-id",
        DATASET,
        "--source-sha256",
        handoff.sha256,
        "--data-root",
        str(scratch / "curated"),
        "--object-root",
        str(scratch / "objects"),
        "--target-id",
        TARGET,
        "--attempt-id",
        ATTEMPT,
    ]

    def without(argv: list[str], *flags: str) -> list[str]:
        kept = list(argv)
        for flag in flags:
            index = kept.index(flag)
            del kept[index : index + 2]
        return kept

    def changed(argv: list[str], flag: str, value: str) -> list[str]:
        kept = list(argv)
        kept[kept.index(flag) + 1] = value
        return kept

    remote = without(checkout, "--registry-root", "--object-root")
    inside = str(handoff.root / "output")
    previews = {
        "checkout": checkout,
        "checkout_settings_file": [*checkout, "--env-file", str(scratch / "neon-settings")],
        "checkout_timeouts": [
            *checkout,
            "--statement-timeout-ms",
            "2147483647",
            "--lock-timeout-ms",
            "1",
        ],
        "https_s3": [*remote, "--backend", "s3", "--bucket", "example-bucket"],
        "https_s3_located": [
            *remote,
            "--backend",
            "s3",
            "--bucket",
            "example-bucket",
            "--endpoint-url",
            "https://storage.example.invalid",
            "--region",
            "auto",
            "--key-prefix",
            "example/raw",
        ],
        "https_local_reuse": [
            *remote,
            "--object-root",
            str(scratch / "objects"),
            "--reuse-verified",
        ],
    }
    refusals = {
        "other_commit": changed(checkout, "--registry-commit", "b" * 40),
        "short_commit": changed(checkout, "--registry-commit", "b" * 39),
        "other_source": changed(checkout, "--source-sha256", "c" * 64),
        "other_dataset": changed(checkout, "--dataset-id", "example-dataset"),
        "bad_target": changed(checkout, "--target-id", "Example Target"),
        "bad_attempt": changed(checkout, "--attempt-id", ATTEMPT.upper()),
        "no_timeout": [*checkout, "--statement-timeout-ms", "0"],
        "long_lock_timeout": [*checkout, "--lock-timeout-ms", "2147483648"],
        "no_storage": without(checkout, "--object-root"),
        "local_and_s3": [*checkout, "--backend", "s3", "--bucket", "example-bucket"],
        "s3_settings_local": [*checkout, "--bucket", "example-bucket"],
        "checkout_reuse": [*checkout, "--reuse-verified"],
        "data_in_checkout": changed(checkout, "--data-root", inside),
        "objects_in_checkout": changed(checkout, "--object-root", inside),
        "no_target": without(checkout, "--target-id"),
        "unknown_flag": [*checkout, "--example"],
        "missing_handoff": changed(checkout, "--handoff", str(scratch / "absent.json")),
    }
    calls: list[Any] = []
    results: dict[str, Any] = {"previews": {}, "refusals": {}, "applied_refusals": {}}
    with (
        _connected(calls, {}),
        _patched(modules.postgres_cli, **_workflow_inputs(modules, calls, handoff.commit)),
    ):
        for name, argv in previews.items():
            results["previews"][name] = _captured(partial(modules.postgres_cli.main, argv), neutral)
        for name, argv in refusals.items():
            results["refusals"][name] = _captured(partial(modules.postgres_cli.main, argv), neutral)
            applied = [*argv, "--apply"]
            results["applied_refusals"][name] = _captured(
                partial(modules.postgres_cli.main, applied), neutral
            )
    tree = sorted(
        path.relative_to(scratch).as_posix()
        for path in scratch.rglob("*")
        if ".git" not in path.relative_to(scratch).parts
    )
    results["calls"] = calls
    results["files"] = tree
    return results


def workflow_apply_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The ONS PostgreSQL workflow's apply, with the refresh, the service check and the
    publication command as stand-ins: the session it sets up, the publications it runs, the
    index rows it adds, and how it stops."""
    neutral = _Neutral(scratch)
    handoff = _handoff(scratch)
    cases: dict[str, dict[str, Any]] = {
        "published": {},
        "not_posix": {"os": "nt"},
        "service_not_ready": {"statuses": ["not_ready"]},
        "preview_refused": {"codes": {"preview local_authority_yoy": 2}},
        "publication_failed": {"codes": {"apply local_authority_yoy": 1}},
        "index_conflict": {"answers": {"indexed": (0,)}},
        "index_drifted": {"drift": True},
    }
    results: dict[str, Any] = {}
    for number, (name, case) in enumerate(cases.items(), start=1):
        # Numbered, as the groups are: curated paths are long, and Windows caps paths at 260.
        directory = scratch / str(number)
        directory.mkdir()
        calls: list[Any] = []
        database = _Database("workflow", calls, answers=case.get("answers"))
        publications = _Publications(
            modules, calls, database, codes=case.get("codes"), drift=case.get("drift", False)
        )

        argv = [
            "--handoff",
            str(handoff.path),
            "--registry-root",
            str(handoff.root),
            "--registry-commit",
            handoff.commit,
            "--dataset-id",
            DATASET,
            "--source-sha256",
            handoff.sha256,
            "--data-root",
            str(directory / "curated"),
            "--object-root",
            str(directory / "objects"),
            "--target-id",
            TARGET,
            "--attempt-id",
            ATTEMPT,
            "--env-file",
            str(directory / "neon-settings"),
            "--statement-timeout-ms",
            "45000",
            "--apply",
        ]
        with (
            _connected(calls, {SERVICE_DSN: database}),
            _patched(
                modules.postgres_cli,
                os=_Os(case.get("os", "posix")),
                run_publication=publications,
                **_workflow_inputs(modules, calls, handoff.commit),
            ),
            _patched(
                modules.postgres_service,
                verify_service=_service(list(case.get("statuses", ["ready"]))),
            ),
        ):
            outcome = _captured(partial(modules.postgres_cli.main, argv), neutral)
        archive = directory / "curated" / "manifests" / "ons_pay_publication"
        evidence = sorted(path.name for path in archive.glob("*.json"))
        results[name] = {**outcome, "calls": neutral.value(calls), "evidence": evidence}
    return results


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    groups: dict[str, Callable[[Any, Path], dict[str, Any]]] = {
        "plan": plan_scenarios,
        "status": status_scenarios,
        "init": init_scenarios,
        "gdp": gdp_scenarios,
        "ons": ons_scenarios,
        "writer": writer_scenarios,
        "publish": publish_scenarios,
        "workflow_preview": workflow_preview_scenarios,
        "workflow_apply": workflow_apply_scenarios,
    }
    results: dict[str, Any] = {}
    for number, (name, scenario) in enumerate(groups.items(), start=1):
        directory = scratch / str(number)
        directory.mkdir()
        with _fixed(modules):
            results[name] = scenario(modules, directory)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "gdp": {
        "preview": {
            "calls": [
                [
                    "selected_publication",
                    {
                        "handoff_dir": "<scratch>/handoff",
                        "root": "<scratch>/work",
                        "sources": "<scratch>/sources",
                    },
                    "<scratch>/prepared.json",
                    "2222222222222222222222222222222222222222222222222222222222222222",
                ],
                [
                    "load_gold",
                    "2222222222222222222222222222222222222222222222222222222222222222",
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "previewed",\n'
                '  "writes": false,\n'
                '  "vintage_sha256": "2222222222222222222222222222222222222222222'
                '222222222222222222222",\n'
                '  "tables": {\n'
                '    "country_economy_year": {\n'
                '      "rows": 3,\n'
                '      "parquet_sha256": '
                '"a0dddf4c813a10c80c853e7848dc90a6b955853d6011a229e28d554e028982c0",\n'
                '      "content_sha256": '
                '"a4ebb9f10034fba324497443cd0646f9b3840a52135ec2705177644cfd60efd1"\n'
                "    },\n"
                '    "eurostat_sector_year": {\n'
                '      "rows": 2,\n'
                '      "parquet_sha256": '
                '"e0c7d3ff73ff265ffdae3b647fc0e3ef6a67a2be09b8a8c5d74e8239b5a69b4b",\n'
                '      "content_sha256": '
                '"bf9e8ce24c9b6aad723c5aab1d7dc167c4d5e16e67eea39175d556ea17349e16"\n'
                "    }\n"
                "  }\n"
                "}\n"
            ),
        },
        "preview_changed": {
            "calls": [
                [
                    "selected_publication",
                    {
                        "handoff_dir": "<scratch>/handoff",
                        "root": "<scratch>/work",
                        "sources": "<scratch>/sources",
                    },
                    "<scratch>/prepared.json",
                    "2222222222222222222222222222222222222222222222222222222222222222",
                ],
                [
                    "load_gold",
                    "2222222222222222222222222222222222222222222222222222222222222222",
                ],
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "publish": {
            "calls": [
                [
                    "deploy_database",
                    {
                        "handoff_dir": "<scratch>/handoff",
                        "root": "<scratch>/work",
                        "sources": "<scratch>/sources",
                    },
                    "<scratch>/prepared.json",
                    "2222222222222222222222222222222222222222222222222222222222222222",
                    {
                        "database": "example_db",
                        "host": "example.neon.tech",
                        "port": 5432,
                        "production": True,
                        "target_id": "neon-prod-gdp",
                    },
                    [
                        "DPL_PRODUCTION_ADMIN_DSN",
                        "DPL_PRODUCTION_READER_DSN",
                        "DPL_PRODUCTION_WRITER_DSN",
                    ],
                    False,
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "published",\n'
                '  "vintage": "22222222222222222222222222222222222222222222222222'
                '22222222222222"\n'
                "}\n"
            ),
        },
        "verify": {
            "calls": [
                [
                    "deploy_database",
                    {
                        "handoff_dir": "<scratch>/handoff",
                        "root": "<scratch>/work",
                        "sources": "<scratch>/sources",
                    },
                    "<scratch>/prepared.json",
                    "2222222222222222222222222222222222222222222222222222222222222222",
                    {
                        "database": "example_db",
                        "host": "example.neon.tech",
                        "port": 5432,
                        "production": True,
                        "target_id": "neon-prod-gdp",
                    },
                    [
                        "DPL_PRODUCTION_ADMIN_DSN",
                        "DPL_PRODUCTION_READER_DSN",
                        "DPL_PRODUCTION_WRITER_DSN",
                    ],
                    True,
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "verified",\n'
                '  "vintage": "22222222222222222222222222222222222222222222222222'
                '22222222222222"\n'
                "}\n"
            ),
        },
    },
    "init": {
        "initialized": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_admin sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "admin",
                    "enter",
                ],
                [
                    "admin",
                    "apply_migrations",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "admin",
                    "initialize_schema",
                ],
                [
                    "admin",
                    "exit",
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "initialized",\n'
                '  "ons": {\n'
                '    "status": "migrated",\n'
                '    "applied": [\n'
                "      1\n"
                "    ]\n"
                "  },\n"
                '  "gdp": {\n'
                '    "status": "initialized",\n'
                '    "schema": "example"\n'
                "  }\n"
                "}\n"
            ),
        },
        "no_settings": {
            "calls": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "other_endpoint": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_admin sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "admin",
                    "enter",
                ],
                [
                    "admin",
                    "exit",
                ],
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
    },
    "ons": {
        "preview": {
            "calls": [],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "previewed",\n'
                '  "writes": false,\n'
                '  "tables": {\n'
                '    "geography_year": {\n'
                '      "rows": 5,\n'
                '      "source_plan_sha256": '
                '"009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",\n'
                '      "expected_sink_sha256": '
                '"483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"\n'
                "    },\n"
                '    "local_authority_yoy": {\n'
                '      "rows": 6,\n'
                '      "source_plan_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                '      "expected_sink_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                "    }\n"
                "  }\n"
                "}\n"
            ),
        },
        "preview_unknown_vintage": {
            "calls": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "publish_no_attempt": {
            "calls": [],
            "status": 2,
            "stderr": (
                "data-platform-lab neon-production: error: Select a canonical "
                "UUID for the publication attempt."
            ),
            "stdout": "",
        },
        "verify": {
            "calls": [
                [
                    "PostgresCatalog",
                    "<scratch>/curated",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    "neon-prod-ons",
                ],
                [
                    "verify_vintage",
                    {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "verified",\n'
                '  "target_id": "neon-prod-ons",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  }\n"
                "}\n"
            ),
        },
        "verify_no_settings": {
            "calls": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
    },
    "plan": {
        "connections": [],
        "plan": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "previewed",\n'
                '  "writes": false,\n'
                '  "database_connected": false,\n'
                '  "ons": {\n'
                '    "operation": "preview",\n'
                '    "writes": false,\n'
                '    "migrations": [\n'
                "      {\n"
                '        "version": 1,\n'
                '        "name": "0001_curated_dataset_service.sql",\n'
                '        "sha256": "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20'
                'dcf25364e31f1ae1889"\n'
                "      }\n"
                "    ],\n"
                '    "roles": [\n'
                '      "dpl_curated_reader",\n'
                '      "dpl_curated_writer"\n'
                "    ],\n"
                '    "relations": [\n'
                '      "public.ons_pay_geography_year",\n'
                '      "public.ons_pay_local_authority_yoy",\n'
                '      "dpl_curated.publications",\n'
                '      "dpl_curated.schema_migrations"\n'
                "    ]\n"
                "  },\n"
                '  "gdp_schema_sha256": '
                '"f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c483c07fa",\n'
                '  "gdp_tables": {\n'
                '    "country_economy_year": 1023,\n'
                '    "country_wealth_year": 858,\n'
                '    "eurostat_sector_year": 31248,\n'
                '    "eurostat_concentration_year": 1736\n'
                "  }\n"
                "}\n"
            ),
        },
        "plan_with_settings": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "previewed",\n'
                '  "writes": false,\n'
                '  "database_connected": false,\n'
                '  "ons": {\n'
                '    "operation": "preview",\n'
                '    "writes": false,\n'
                '    "migrations": [\n'
                "      {\n"
                '        "version": 1,\n'
                '        "name": "0001_curated_dataset_service.sql",\n'
                '        "sha256": "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20'
                'dcf25364e31f1ae1889"\n'
                "      }\n"
                "    ],\n"
                '    "roles": [\n'
                '      "dpl_curated_reader",\n'
                '      "dpl_curated_writer"\n'
                "    ],\n"
                '    "relations": [\n'
                '      "public.ons_pay_geography_year",\n'
                '      "public.ons_pay_local_authority_yoy",\n'
                '      "dpl_curated.publications",\n'
                '      "dpl_curated.schema_migrations"\n'
                "    ]\n"
                "  },\n"
                '  "gdp_schema_sha256": '
                '"f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c483c07fa",\n'
                '  "gdp_tables": {\n'
                '    "country_economy_year": 1023,\n'
                '    "country_wealth_year": 858,\n'
                '    "eurostat_sector_year": 31248,\n'
                '    "eurostat_concentration_year": 1736\n'
                "  }\n"
                "}\n"
            ),
        },
        "refusals": {
            "abbreviated_host": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: the following "
                    "arguments are required: --db-host"
                ),
                "stdout": "",
            },
            "init_unconfirmed": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Production writes "
                    "require --confirm-host matching the reviewed --db-host."
                ),
                "stdout": "",
            },
            "no_database": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: the following "
                    "arguments are required: --db-name"
                ),
                "stdout": "",
            },
            "plan_confirmed": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: --confirm-host "
                    "applies only to explicit production write operations."
                ),
                "stdout": "",
            },
            "preview_gdp_partial": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Select the exact "
                    "verified GDP preparation and local artifacts."
                ),
                "stdout": "",
            },
            "preview_ons_no_commit": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Select the existing "
                    "ONS curated root and full source pins."
                ),
                "stdout": "",
            },
            "preview_ons_no_root": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Select the existing "
                    "ONS curated root and full source pins."
                ),
                "stdout": "",
            },
            "preview_ons_no_source": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Select the full ONS source SHA-256."
                ),
                "stdout": "",
            },
            "publish_gdp_none": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Select the exact "
                    "verified GDP preparation and local artifacts."
                ),
                "stdout": "",
            },
            "publish_gdp_other_host": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Production writes "
                    "require --confirm-host matching the reviewed --db-host."
                ),
                "stdout": "",
            },
            "publish_ons_unconfirmed": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: Production writes "
                    "require --confirm-host matching the reviewed --db-host."
                ),
                "stdout": "",
            },
            "status_confirmed": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: --confirm-host "
                    "applies only to explicit production write operations."
                ),
                "stdout": "",
            },
            "verify_ons_confirmed": {
                "status": 2,
                "stderr": (
                    "data-platform-lab neon-production: error: --confirm-host "
                    "applies only to explicit production write operations."
                ),
                "stdout": "",
            },
        },
        "targets": {
            "database_long": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
            "database_longest": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "status": "previewed",\n'
                    '  "writes": false,\n'
                    '  "database_connected": false,\n'
                    '  "ons": {\n'
                    '    "operation": "preview",\n'
                    '    "writes": false,\n'
                    '    "migrations": [\n'
                    "      {\n"
                    '        "version": 1,\n'
                    '        "name": "0001_curated_dataset_service.sql",\n'
                    '        "sha256": "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20'
                    'dcf25364e31f1ae1889"\n'
                    "      }\n"
                    "    ],\n"
                    '    "roles": [\n'
                    '      "dpl_curated_reader",\n'
                    '      "dpl_curated_writer"\n'
                    "    ],\n"
                    '    "relations": [\n'
                    '      "public.ons_pay_geography_year",\n'
                    '      "public.ons_pay_local_authority_yoy",\n'
                    '      "dpl_curated.publications",\n'
                    '      "dpl_curated.schema_migrations"\n'
                    "    ]\n"
                    "  },\n"
                    '  "gdp_schema_sha256": '
                    '"f3b7195396b4d25d48e35917d3fab490ef4cf8bd227654888bbb338c483c07fa",\n'
                    '  "gdp_tables": {\n'
                    '    "country_economy_year": 1023,\n'
                    '    "country_wealth_year": 858,\n'
                    '    "eurostat_sector_year": 31248,\n'
                    '    "eurostat_concentration_year": 1736\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "database_space": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
            "loopback": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
            "neon_prefix": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
            "not_neon": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
            "pooler": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
            "uppercase": {
                "status": 1,
                "stderr": (
                    "Production stage incomplete. Inspect private settings and "
                    "evidence; verify the exact vintage before retrying possible "
                    "committed writes."
                ),
                "stdout": "",
            },
        },
    },
    "publish": {
        "attempt_not_canonical": {
            "calls": [],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "drifted": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "index_conflict": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "statement_timeout",
                        "60000ms",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "writer",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "writer",
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/bb471f77fe18d96d6b30b1446ca7ba"
                            "4af89b967df44a709b8a53f63a3737f3e0.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/bb471f77fe18d96d6b30b1446ca7ba"
                            "4af89b967df44a709b8a53f63a3737f3e0.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor closed",
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [
                "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9.json",
                "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0.json",
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "index_drifted": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "statement_timeout",
                        "60000ms",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "writer",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "writer",
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [
                "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9.json",
                "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0.json",
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "not_posix": {
            "calls": [],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "one_login": {
            "calls": [],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "publication_failed": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "statement_timeout",
                        "60000ms",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "writer",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "writer",
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [
                "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0.json",
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "published": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "statement_timeout",
                        "60000ms",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "writer",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "writer",
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/bb471f77fe18d96d6b30b1446ca7ba"
                            "4af89b967df44a709b8a53f63a3737f3e0.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/bb471f77fe18d96d6b30b1446ca7ba"
                            "4af89b967df44a709b8a53f63a3737f3e0.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor closed",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                        "ons-gross-median-weekly-pay",
                        "local_authority_yoy",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        6,
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",
                        "datetime: 2026-12-06T12:02:00+00:00",
                        (
                            "manifests/ons_pay_publication/9e0d2082ba52b3e81b64cd6b04bc39"
                            "ee071ce35caaf9988d8b293286849d59d9.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                        "ons-gross-median-weekly-pay",
                        "local_authority_yoy",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        6,
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",
                        "datetime: 2026-12-06T12:02:00+00:00",
                        (
                            "manifests/ons_pay_publication/9e0d2082ba52b3e81b64cd6b04bc39"
                            "ee071ce35caaf9988d8b293286849d59d9.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor closed",
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "writer",
                    "exit",
                ],
                [
                    "PostgresCatalog",
                    "<scratch>/curated",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    "neon-prod-ons",
                ],
                [
                    "verify_vintage",
                    {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
            ],
            "evidence": [
                "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9.json",
                "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0.json",
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "verified",\n'
                '  "target_id": "neon-prod-ons",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  }\n"
                "}\n"
            ),
        },
        "published_again": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "statement_timeout",
                        "60000ms",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT pg_catalog.set_config(%s,%s,false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "writer",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "neon-prod-ons",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "writer",
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/bb471f77fe18d96d6b30b1446ca7ba"
                            "4af89b967df44a709b8a53f63a3737f3e0.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/bb471f77fe18d96d6b30b1446ca7ba"
                            "4af89b967df44a709b8a53f63a3737f3e0.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor closed",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                        "ons-gross-median-weekly-pay",
                        "local_authority_yoy",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        6,
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",
                        "datetime: 2026-12-06T12:02:00+00:00",
                        (
                            "manifests/ons_pay_publication/9e0d2082ba52b3e81b64cd6b04bc39"
                            "ee071ce35caaf9988d8b293286849d59d9.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor",
                ],
                [
                    "writer",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                        "ons-gross-median-weekly-pay",
                        "local_authority_yoy",
                        "neon-prod-ons",
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        6,
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",
                        "datetime: 2026-12-06T12:02:00+00:00",
                        (
                            "manifests/ons_pay_publication/9e0d2082ba52b3e81b64cd6b04bc39"
                            "ee071ce35caaf9988d8b293286849d59d9.json"
                        ),
                    ],
                ],
                [
                    "writer",
                    "cursor closed",
                ],
                [
                    "writer",
                    "commit",
                ],
                [
                    "writer",
                    "exit",
                ],
                [
                    "PostgresCatalog",
                    "<scratch>/curated",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    "neon-prod-ons",
                ],
                [
                    "verify_vintage",
                    {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
            ],
            "evidence": [
                "9e0d2082ba52b3e81b64cd6b04bc39ee071ce35caaf9988d8b293286849d59d9.json",
                "bb471f77fe18d96d6b30b1446ca7ba4af89b967df44a709b8a53f63a3737f3e0.json",
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "verified",\n'
                '  "target_id": "neon-prod-ons",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  }\n"
                "}\n"
            ),
        },
        "reader_elevated": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "reader_not_ready": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "writer_elevated": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "rollback",
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "writer_not_ready": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "writer_other_endpoint": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_writer sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "writer",
                    "enter",
                ],
                [
                    "writer",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
    },
    "status": {
        "count_not_integer": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    (
                        "SELECT count(*) FROM unnest(%s::text[]) name WHERE "
                        "pg_catalog.to_regclass(name) IS NOT NULL"
                    ),
                    [
                        [
                            "dpl_gdp_v1.schema_contract",
                            "dpl_gdp_v1.vintages",
                            "dpl_gdp_v1.country_economy_year",
                            "dpl_gdp_v1.country_wealth_year",
                            "dpl_gdp_v1.eurostat_sector_year",
                            "dpl_gdp_v1.eurostat_concentration_year",
                        ],
                    ],
                ],
                [
                    "reader",
                    "require_reader",
                ],
                [
                    "reader",
                    "verify_schema",
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM public.ons_pay_geography_year",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "development_settings": {
            "calls": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "elevated_reader": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "gdp_absent": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    (
                        "SELECT count(*) FROM unnest(%s::text[]) name WHERE "
                        "pg_catalog.to_regclass(name) IS NOT NULL"
                    ),
                    [
                        [
                            "dpl_gdp_v1.schema_contract",
                            "dpl_gdp_v1.vintages",
                            "dpl_gdp_v1.country_economy_year",
                            "dpl_gdp_v1.country_wealth_year",
                            "dpl_gdp_v1.eurostat_sector_year",
                            "dpl_gdp_v1.eurostat_concentration_year",
                        ],
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM public.ons_pay_geography_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM public.ons_pay_local_authority_yoy",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 2,
            "stderr": "Production schema is not ready.",
            "stdout": (
                "{\n"
                '  "status": "not_ready",\n'
                '  "writes": false,\n'
                '  "ons": {\n'
                '    "status": "ready",\n'
                '    "service": "example report"\n'
                "  },\n"
                '  "gdp_schema_ready": false,\n'
                '  "relation_row_counts": {\n'
                '    "public.ons_pay_geography_year": 2,\n'
                '    "public.ons_pay_local_authority_yoy": 1\n'
                "  },\n"
                '  "accepted_vintages_verified": false\n'
                "}\n"
            ),
        },
        "neither": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    (
                        "SELECT count(*) FROM unnest(%s::text[]) name WHERE "
                        "pg_catalog.to_regclass(name) IS NOT NULL"
                    ),
                    [
                        [
                            "dpl_gdp_v1.schema_contract",
                            "dpl_gdp_v1.vintages",
                            "dpl_gdp_v1.country_economy_year",
                            "dpl_gdp_v1.country_wealth_year",
                            "dpl_gdp_v1.eurostat_sector_year",
                            "dpl_gdp_v1.eurostat_concentration_year",
                        ],
                    ],
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 2,
            "stderr": "Production schema is not ready.",
            "stdout": (
                "{\n"
                '  "status": "not_ready",\n'
                '  "writes": false,\n'
                '  "ons": {\n'
                '    "status": "not_ready",\n'
                '    "service": "example report"\n'
                "  },\n"
                '  "gdp_schema_ready": false,\n'
                '  "relation_row_counts": {},\n'
                '  "accepted_vintages_verified": false\n'
                "}\n"
            ),
        },
        "no_count": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    (
                        "SELECT count(*) FROM unnest(%s::text[]) name WHERE "
                        "pg_catalog.to_regclass(name) IS NOT NULL"
                    ),
                    [
                        [
                            "dpl_gdp_v1.schema_contract",
                            "dpl_gdp_v1.vintages",
                            "dpl_gdp_v1.country_economy_year",
                            "dpl_gdp_v1.country_wealth_year",
                            "dpl_gdp_v1.eurostat_sector_year",
                            "dpl_gdp_v1.eurostat_concentration_year",
                        ],
                    ],
                ],
                [
                    "reader",
                    "require_reader",
                ],
                [
                    "reader",
                    "verify_schema",
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.country_economy_year",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "no_settings": {
            "calls": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "ons_not_ready": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    (
                        "SELECT count(*) FROM unnest(%s::text[]) name WHERE "
                        "pg_catalog.to_regclass(name) IS NOT NULL"
                    ),
                    [
                        [
                            "dpl_gdp_v1.schema_contract",
                            "dpl_gdp_v1.vintages",
                            "dpl_gdp_v1.country_economy_year",
                            "dpl_gdp_v1.country_wealth_year",
                            "dpl_gdp_v1.eurostat_sector_year",
                            "dpl_gdp_v1.eurostat_concentration_year",
                        ],
                    ],
                ],
                [
                    "reader",
                    "require_reader",
                ],
                [
                    "reader",
                    "verify_schema",
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.country_economy_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.country_wealth_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.eurostat_sector_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.eurostat_concentration_year",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 2,
            "stderr": "Production schema is not ready.",
            "stdout": (
                "{\n"
                '  "status": "not_ready",\n'
                '  "writes": false,\n'
                '  "ons": {\n'
                '    "status": "not_ready",\n'
                '    "service": "example report"\n'
                "  },\n"
                '  "gdp_schema_ready": true,\n'
                '  "relation_row_counts": {\n'
                '    "dpl_gdp_v1.country_economy_year": 31,\n'
                '    "dpl_gdp_v1.country_wealth_year": 30,\n'
                '    "dpl_gdp_v1.eurostat_sector_year": 31,\n'
                '    "dpl_gdp_v1.eurostat_concentration_year": 38\n'
                "  },\n"
                '  "accepted_vintages_verified": false\n'
                "}\n"
            ),
        },
        "other_endpoint": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "pooled_settings": {
            "calls": [],
            "status": 1,
            "stderr": (
                "Production stage incomplete. Inspect private settings and "
                "evidence; verify the exact vintage before retrying possible "
                "committed writes."
            ),
            "stdout": "",
        },
        "ready": {
            "calls": [
                [
                    "connect",
                    (
                        "host=example.neon.tech port=5432 dbname=example_db "
                        "user=example_reader sslmode=verify-full"
                    ),
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "reader",
                    "enter",
                ],
                [
                    "reader",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL statement_timeout = '60000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "reader",
                    "execute",
                    (
                        "SELECT count(*) FROM unnest(%s::text[]) name WHERE "
                        "pg_catalog.to_regclass(name) IS NOT NULL"
                    ),
                    [
                        [
                            "dpl_gdp_v1.schema_contract",
                            "dpl_gdp_v1.vintages",
                            "dpl_gdp_v1.country_economy_year",
                            "dpl_gdp_v1.country_wealth_year",
                            "dpl_gdp_v1.eurostat_sector_year",
                            "dpl_gdp_v1.eurostat_concentration_year",
                        ],
                    ],
                ],
                [
                    "reader",
                    "require_reader",
                ],
                [
                    "reader",
                    "verify_schema",
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM public.ons_pay_geography_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM public.ons_pay_local_authority_yoy",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.country_economy_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.country_wealth_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.eurostat_sector_year",
                    None,
                ],
                [
                    "reader",
                    "execute",
                    "SELECT count(*) FROM dpl_gdp_v1.eurostat_concentration_year",
                    None,
                ],
                [
                    "reader",
                    "rollback",
                ],
                [
                    "reader",
                    "exit",
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "schema_ready",\n'
                '  "writes": false,\n'
                '  "ons": {\n'
                '    "status": "ready",\n'
                '    "service": "example report"\n'
                "  },\n"
                '  "gdp_schema_ready": true,\n'
                '  "relation_row_counts": {\n'
                '    "public.ons_pay_geography_year": 2,\n'
                '    "public.ons_pay_local_authority_yoy": 1,\n'
                '    "dpl_gdp_v1.country_economy_year": 31,\n'
                '    "dpl_gdp_v1.country_wealth_year": 30,\n'
                '    "dpl_gdp_v1.eurostat_sector_year": 31,\n'
                '    "dpl_gdp_v1.eurostat_concentration_year": 38\n'
                "  },\n"
                '  "accepted_vintages_verified": false\n'
                "}\n"
            ),
        },
    },
    "workflow_apply": {
        "index_conflict": {
            "calls": [
                [
                    "_postgres_address",
                    "<scratch>/6/neon-settings",
                ],
                [
                    "connect",
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "workflow",
                    "enter",
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "statement_timeout",
                        "45000ms",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "refresh_ons_pay",
                    [
                        {
                            "expected_manifest_sha256": (
                                "f93f54fe47a453b0afbac97a08fc32da5990d40f1da301a066b0dc9f0befd0b3"
                            ),
                            "manifest_path": "<scratch>/handoff.json",
                            "registry_root": "<scratch>/registry",
                        },
                    ],
                    "LocalBlobStore",
                    "<scratch>/6/curated",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/6/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/6/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/6/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "workflow",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/6/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "workflow",
                ],
                [
                    "workflow",
                    "rollback",
                ],
                [
                    "workflow",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "example-target",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "be66fe204b3a7d9c5460db06159d815eb57277425579562e206522f48ef59b74",
                        "f149d29505439bb423ad26aaf337564a2af4fc7e68a4e683c0fda9045564cd7c",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/dab6ef3b180515ec0b3e716b5edfe7"
                            "f4359c5fe93fa47a669cd12d25335cfd5e.json"
                        ),
                    ],
                ],
                [
                    "workflow",
                    "cursor",
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "example-target",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "be66fe204b3a7d9c5460db06159d815eb57277425579562e206522f48ef59b74",
                        "f149d29505439bb423ad26aaf337564a2af4fc7e68a4e683c0fda9045564cd7c",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/dab6ef3b180515ec0b3e716b5edfe7"
                            "f4359c5fe93fa47a669cd12d25335cfd5e.json"
                        ),
                    ],
                ],
                [
                    "workflow",
                    "cursor closed",
                ],
                [
                    "workflow",
                    "exit",
                ],
            ],
            "evidence": [
                "6d414ba43cd48fb426e40458323c9cb400802ef65c987ba7b1f77a9dafedf2e9.json",
                "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e.json",
            ],
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "failed",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/6/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/6/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [\n'
                "    {\n"
                '      "status": "published",\n'
                '      "table": "geography_year",\n'
                '      "evidence": "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47'
                'a669cd12d25335cfd5e"\n'
                "    },\n"
                "    {\n"
                '      "status": "published",\n'
                '      "table": "local_authority_yoy",\n'
                '      "evidence": "6d414ba43cd48fb426e40458323c9cb400802ef65c987'
                'ba7b1f77a9dafedf2e9"\n'
                "    }\n"
                "  ],\n"
                '  "refresh_receipt": '
                '"<scratch>/6/ingestion-bdb9fffc15d5c5e004ae793175b90ba1c00d90ae.'
                'json",\n'
                '  "error": "Preflight or execution failed; inspect '
                'configuration and durable receipts."\n'
                "}\n"
            ),
        },
        "index_drifted": {
            "calls": [
                [
                    "_postgres_address",
                    "<scratch>/7/neon-settings",
                ],
                [
                    "connect",
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "workflow",
                    "enter",
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "statement_timeout",
                        "45000ms",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "refresh_ons_pay",
                    [
                        {
                            "expected_manifest_sha256": (
                                "f93f54fe47a453b0afbac97a08fc32da5990d40f1da301a066b0dc9f0befd0b3"
                            ),
                            "manifest_path": "<scratch>/handoff.json",
                            "registry_root": "<scratch>/registry",
                        },
                    ],
                    "LocalBlobStore",
                    "<scratch>/7/curated",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/7/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/7/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/7/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "workflow",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/7/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "workflow",
                ],
                [
                    "workflow",
                    "rollback",
                ],
                [
                    "workflow",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "workflow",
                    "exit",
                ],
            ],
            "evidence": [
                "6d414ba43cd48fb426e40458323c9cb400802ef65c987ba7b1f77a9dafedf2e9.json",
                "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e.json",
            ],
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "failed",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/7/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/7/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [\n'
                "    {\n"
                '      "status": "published",\n'
                '      "table": "geography_year",\n'
                '      "evidence": "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47'
                'a669cd12d25335cfd5e"\n'
                "    },\n"
                "    {\n"
                '      "status": "published",\n'
                '      "table": "local_authority_yoy",\n'
                '      "evidence": "6d414ba43cd48fb426e40458323c9cb400802ef65c987'
                'ba7b1f77a9dafedf2e9"\n'
                "    }\n"
                "  ],\n"
                '  "refresh_receipt": '
                '"<scratch>/7/ingestion-bdb9fffc15d5c5e004ae793175b90ba1c00d90ae.'
                'json",\n'
                '  "error": "Preflight or execution failed; inspect '
                'configuration and durable receipts."\n'
                "}\n"
            ),
        },
        "not_posix": {
            "calls": [],
            "evidence": [],
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "failed",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/2/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/2/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [],\n'
                '  "error": "Preflight or execution failed; inspect '
                'configuration and durable receipts."\n'
                "}\n"
            ),
        },
        "preview_refused": {
            "calls": [
                [
                    "_postgres_address",
                    "<scratch>/4/neon-settings",
                ],
                [
                    "connect",
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "workflow",
                    "enter",
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "statement_timeout",
                        "45000ms",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "refresh_ons_pay",
                    [
                        {
                            "expected_manifest_sha256": (
                                "f93f54fe47a453b0afbac97a08fc32da5990d40f1da301a066b0dc9f0befd0b3"
                            ),
                            "manifest_path": "<scratch>/handoff.json",
                            "registry_root": "<scratch>/registry",
                        },
                    ],
                    "LocalBlobStore",
                    "<scratch>/4/curated",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/4/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/4/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "workflow",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 2,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "failed",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/4/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/4/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [\n'
                "    {\n"
                '      "status": "failed",\n'
                '      "mode": "preview",\n'
                '      "table": "local_authority_yoy"\n'
                "    }\n"
                "  ],\n"
                '  "refresh_receipt": '
                '"<scratch>/4/ingestion-bdb9fffc15d5c5e004ae793175b90ba1c00d90ae.'
                'json"\n'
                "}\n"
            ),
        },
        "publication_failed": {
            "calls": [
                [
                    "_postgres_address",
                    "<scratch>/5/neon-settings",
                ],
                [
                    "connect",
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "workflow",
                    "enter",
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "statement_timeout",
                        "45000ms",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "refresh_ons_pay",
                    [
                        {
                            "expected_manifest_sha256": (
                                "f93f54fe47a453b0afbac97a08fc32da5990d40f1da301a066b0dc9f0befd0b3"
                            ),
                            "manifest_path": "<scratch>/handoff.json",
                            "registry_root": "<scratch>/registry",
                        },
                    ],
                    "LocalBlobStore",
                    "<scratch>/5/curated",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/5/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/5/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/5/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "workflow",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/5/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "workflow",
                ],
                [
                    "workflow",
                    "exit",
                ],
            ],
            "evidence": [
                "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e.json",
            ],
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "failed",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/5/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/5/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [\n'
                "    {\n"
                '      "status": "published",\n'
                '      "table": "geography_year",\n'
                '      "evidence": "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47'
                'a669cd12d25335cfd5e"\n'
                "    },\n"
                "    {\n"
                '      "status": "failed",\n'
                '      "mode": "apply",\n'
                '      "table": "local_authority_yoy"\n'
                "    }\n"
                "  ],\n"
                '  "refresh_receipt": '
                '"<scratch>/5/ingestion-bdb9fffc15d5c5e004ae793175b90ba1c00d90ae.'
                'json"\n'
                "}\n"
            ),
        },
        "published": {
            "calls": [
                [
                    "_postgres_address",
                    "<scratch>/1/neon-settings",
                ],
                [
                    "connect",
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "workflow",
                    "enter",
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "statement_timeout",
                        "45000ms",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "refresh_ons_pay",
                    [
                        {
                            "expected_manifest_sha256": (
                                "f93f54fe47a453b0afbac97a08fc32da5990d40f1da301a066b0dc9f0befd0b3"
                            ),
                            "manifest_path": "<scratch>/handoff.json",
                            "registry_root": "<scratch>/registry",
                        },
                    ],
                    "LocalBlobStore",
                    "<scratch>/1/curated",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/1/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/1/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                    ],
                    None,
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/1/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "geography_year",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                    ],
                    "workflow",
                ],
                [
                    "run_publication",
                    [
                        "--data-root",
                        "<scratch>/1/curated",
                        "--model-version",
                        "1",
                        "--registry-commit",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "--source-sha256",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "--table",
                        "local_authority_yoy",
                        "--sink",
                        "postgresql",
                        "--target-id",
                        "example-target",
                        "--apply",
                        "--record-evidence",
                        "--attempt-id",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                    ],
                    "workflow",
                ],
                [
                    "workflow",
                    "rollback",
                ],
                [
                    "workflow",
                    "execute",
                    (
                        "LOCK TABLE public.ons_pay_geography_year, "
                        "public.ons_pay_local_authority_yoy IN SHARE MODE"
                    ),
                    None,
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:313cf9dd7bb040fc4eba339b2550ff840b2ab9cf92406d70eec854c8a6d00819",
                    [
                        1,
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "example-target",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "be66fe204b3a7d9c5460db06159d815eb57277425579562e206522f48ef59b74",
                        "f149d29505439bb423ad26aaf337564a2af4fc7e68a4e683c0fda9045564cd7c",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/dab6ef3b180515ec0b3e716b5edfe7"
                            "f4359c5fe93fa47a669cd12d25335cfd5e.json"
                        ),
                    ],
                ],
                [
                    "workflow",
                    "cursor",
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e",
                        "6c049d56-1707-5e34-940f-b79f52d8bcea",
                        "ons-gross-median-weekly-pay",
                        "geography_year",
                        "example-target",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        5,
                        "be66fe204b3a7d9c5460db06159d815eb57277425579562e206522f48ef59b74",
                        "f149d29505439bb423ad26aaf337564a2af4fc7e68a4e683c0fda9045564cd7c",
                        "datetime: 2026-12-06T12:01:00+00:00",
                        (
                            "manifests/ons_pay_publication/dab6ef3b180515ec0b3e716b5edfe7"
                            "f4359c5fe93fa47a669cd12d25335cfd5e.json"
                        ),
                    ],
                ],
                [
                    "workflow",
                    "cursor closed",
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    [
                        1,
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        100001,
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:0e364bff6406cd49f8ab01d59dc7286eaef71e713252aa1f23681e3ddddf8e9d",
                    [
                        "6d414ba43cd48fb426e40458323c9cb400802ef65c987ba7b1f77a9dafedf2e9",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                        "ons-gross-median-weekly-pay",
                        "local_authority_yoy",
                        "example-target",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        6,
                        "aac4cbacb429c69ca36e573aaf79f6a1e2c56c460d37c10c0c562a92a8bfa86c",
                        "7b9a9472084b60d6e1dd0622f711bc5331811ae4d446923965b354ab3321c86f",
                        "datetime: 2026-12-06T12:02:00+00:00",
                        (
                            "manifests/ons_pay_publication/6d414ba43cd48fb426e40458323c9c"
                            "b400802ef65c987ba7b1f77a9dafedf2e9.json"
                        ),
                    ],
                ],
                [
                    "workflow",
                    "cursor",
                ],
                [
                    "workflow",
                    "execute",
                    "sha256:fe287d7278252f1fc428b5ad2ee82169be3474bdd7a119f68b147fc0fbf763fe",
                    [
                        "6d414ba43cd48fb426e40458323c9cb400802ef65c987ba7b1f77a9dafedf2e9",
                        "538c2aca-70b1-5ad8-b3cb-3ea7427b112e",
                        "ons-gross-median-weekly-pay",
                        "local_authority_yoy",
                        "example-target",
                        "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1,
                        6,
                        "aac4cbacb429c69ca36e573aaf79f6a1e2c56c460d37c10c0c562a92a8bfa86c",
                        "7b9a9472084b60d6e1dd0622f711bc5331811ae4d446923965b354ab3321c86f",
                        "datetime: 2026-12-06T12:02:00+00:00",
                        (
                            "manifests/ons_pay_publication/6d414ba43cd48fb426e40458323c9c"
                            "b400802ef65c987ba7b1f77a9dafedf2e9.json"
                        ),
                    ],
                ],
                [
                    "workflow",
                    "cursor closed",
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "exit",
                ],
            ],
            "evidence": [
                "6d414ba43cd48fb426e40458323c9cb400802ef65c987ba7b1f77a9dafedf2e9.json",
                "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47a669cd12d25335cfd5e.json",
            ],
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "published",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/1/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/1/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [\n'
                "    {\n"
                '      "status": "published",\n'
                '      "table": "geography_year",\n'
                '      "evidence": "dab6ef3b180515ec0b3e716b5edfe7f4359c5fe93fa47'
                'a669cd12d25335cfd5e"\n'
                "    },\n"
                "    {\n"
                '      "status": "published",\n'
                '      "table": "local_authority_yoy",\n'
                '      "evidence": "6d414ba43cd48fb426e40458323c9cb400802ef65c987'
                'ba7b1f77a9dafedf2e9"\n'
                "    }\n"
                "  ],\n"
                '  "refresh_receipt": '
                '"<scratch>/1/ingestion-bdb9fffc15d5c5e004ae793175b90ba1c00d90ae.'
                'json"\n'
                "}\n"
            ),
        },
        "service_not_ready": {
            "calls": [
                [
                    "_postgres_address",
                    "<scratch>/3/neon-settings",
                ],
                [
                    "connect",
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
                [
                    "workflow",
                    "enter",
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "search_path",
                        "public, pg_catalog",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "statement_timeout",
                        "45000ms",
                    ],
                ],
                [
                    "workflow",
                    "execute",
                    "SELECT pg_catalog.set_config(%s, %s, false)",
                    [
                        "lock_timeout",
                        "5000ms",
                    ],
                ],
                [
                    "workflow",
                    "commit",
                ],
                [
                    "workflow",
                    "verify_service",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "workflow",
                    "exit",
                ],
            ],
            "evidence": [],
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "apply",\n'
                '  "status": "failed",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                '301a066b0dc9f0befd0b3",\n'
                '  "source_mode": "checkout",\n'
                '  "handoff": "<scratch>/handoff.json",\n'
                '  "registry_root": "<scratch>/registry",\n'
                '  "data_root": "<scratch>/3/curated",\n'
                '  "raw_storage": {\n'
                '    "backend": "local",\n'
                '    "object_root": "<scratch>/3/objects"\n'
                "  },\n"
                '  "reuse_verified": false,\n'
                '  "timeouts_ms": {\n'
                '    "statement": 45000,\n'
                '    "lock": 5000\n'
                "  },\n"
                '  "attempts": {\n'
                '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                "  },\n"
                '  "actions": [\n'
                '    "verify_service",\n'
                '    "ingest",\n'
                '    "curate",\n'
                '    "publish_both",\n'
                '    "reconcile",\n'
                '    "index"\n'
                "  ],\n"
                '  "publications": [],\n'
                '  "error": "Preflight or execution failed; inspect '
                'configuration and durable receipts."\n'
                "}\n"
            ),
        },
    },
    "workflow_preview": {
        "applied_refusals": {
            "bad_attempt": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "bad_target": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "checkout_reuse": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "data_in_checkout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "local_and_s3": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "long_lock_timeout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "missing_handoff": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "no_storage": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "no_target": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "no_timeout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "objects_in_checkout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "other_commit": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "other_dataset": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "other_source": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "s3_settings_local": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "short_commit": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "unknown_flag": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
        },
        "calls": [],
        "files": [
            "handoff.json",
            "registry",
            "registry/datasets",
            "registry/datasets/ons-gross-median-weekly-pay",
            "registry/datasets/ons-gross-median-weekly-pay/raw",
            "registry/datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",
        ],
        "previews": {
            "checkout": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "target_id": "example-target",\n'
                    '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                    '301a066b0dc9f0befd0b3",\n'
                    '  "source_mode": "checkout",\n'
                    '  "handoff": "<scratch>/handoff.json",\n'
                    '  "registry_root": "<scratch>/registry",\n'
                    '  "data_root": "<scratch>/curated",\n'
                    '  "raw_storage": {\n'
                    '    "backend": "local",\n'
                    '    "object_root": "<scratch>/objects"\n'
                    "  },\n"
                    '  "reuse_verified": false,\n'
                    '  "timeouts_ms": {\n'
                    '    "statement": 30000,\n'
                    '    "lock": 5000\n'
                    "  },\n"
                    '  "attempts": {\n'
                    '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                    '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                    "  },\n"
                    '  "actions": [\n'
                    '    "verify_service",\n'
                    '    "ingest",\n'
                    '    "curate",\n'
                    '    "publish_both",\n'
                    '    "reconcile",\n'
                    '    "index"\n'
                    "  ],\n"
                    '  "publications": []\n'
                    "}\n"
                ),
            },
            "checkout_settings_file": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "target_id": "example-target",\n'
                    '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                    '301a066b0dc9f0befd0b3",\n'
                    '  "source_mode": "checkout",\n'
                    '  "handoff": "<scratch>/handoff.json",\n'
                    '  "registry_root": "<scratch>/registry",\n'
                    '  "data_root": "<scratch>/curated",\n'
                    '  "raw_storage": {\n'
                    '    "backend": "local",\n'
                    '    "object_root": "<scratch>/objects"\n'
                    "  },\n"
                    '  "reuse_verified": false,\n'
                    '  "timeouts_ms": {\n'
                    '    "statement": 30000,\n'
                    '    "lock": 5000\n'
                    "  },\n"
                    '  "attempts": {\n'
                    '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                    '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                    "  },\n"
                    '  "actions": [\n'
                    '    "verify_service",\n'
                    '    "ingest",\n'
                    '    "curate",\n'
                    '    "publish_both",\n'
                    '    "reconcile",\n'
                    '    "index"\n'
                    "  ],\n"
                    '  "publications": []\n'
                    "}\n"
                ),
            },
            "checkout_timeouts": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "target_id": "example-target",\n'
                    '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                    '301a066b0dc9f0befd0b3",\n'
                    '  "source_mode": "checkout",\n'
                    '  "handoff": "<scratch>/handoff.json",\n'
                    '  "registry_root": "<scratch>/registry",\n'
                    '  "data_root": "<scratch>/curated",\n'
                    '  "raw_storage": {\n'
                    '    "backend": "local",\n'
                    '    "object_root": "<scratch>/objects"\n'
                    "  },\n"
                    '  "reuse_verified": false,\n'
                    '  "timeouts_ms": {\n'
                    '    "statement": 2147483647,\n'
                    '    "lock": 1\n'
                    "  },\n"
                    '  "attempts": {\n'
                    '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                    '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                    "  },\n"
                    '  "actions": [\n'
                    '    "verify_service",\n'
                    '    "ingest",\n'
                    '    "curate",\n'
                    '    "publish_both",\n'
                    '    "reconcile",\n'
                    '    "index"\n'
                    "  ],\n"
                    '  "publications": []\n'
                    "}\n"
                ),
            },
            "https_local_reuse": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "target_id": "example-target",\n'
                    '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                    '301a066b0dc9f0befd0b3",\n'
                    '  "source_mode": "https",\n'
                    '  "handoff": "<scratch>/handoff.json",\n'
                    '  "registry_root": null,\n'
                    '  "data_root": "<scratch>/curated",\n'
                    '  "raw_storage": {\n'
                    '    "backend": "local",\n'
                    '    "object_root": "<scratch>/objects"\n'
                    "  },\n"
                    '  "reuse_verified": true,\n'
                    '  "timeouts_ms": {\n'
                    '    "statement": 30000,\n'
                    '    "lock": 5000\n'
                    "  },\n"
                    '  "attempts": {\n'
                    '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                    '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                    "  },\n"
                    '  "actions": [\n'
                    '    "verify_service",\n'
                    '    "ingest",\n'
                    '    "curate",\n'
                    '    "publish_both",\n'
                    '    "reconcile",\n'
                    '    "index"\n'
                    "  ],\n"
                    '  "publications": []\n'
                    "}\n"
                ),
            },
            "https_s3": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "target_id": "example-target",\n'
                    '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                    '301a066b0dc9f0befd0b3",\n'
                    '  "source_mode": "https",\n'
                    '  "handoff": "<scratch>/handoff.json",\n'
                    '  "registry_root": null,\n'
                    '  "data_root": "<scratch>/curated",\n'
                    '  "raw_storage": {\n'
                    '    "backend": "s3",\n'
                    '    "bucket": "example-bucket",\n'
                    '    "key_prefix": ""\n'
                    "  },\n"
                    '  "reuse_verified": false,\n'
                    '  "timeouts_ms": {\n'
                    '    "statement": 30000,\n'
                    '    "lock": 5000\n'
                    "  },\n"
                    '  "attempts": {\n'
                    '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                    '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                    "  },\n"
                    '  "actions": [\n'
                    '    "verify_service",\n'
                    '    "ingest",\n'
                    '    "curate",\n'
                    '    "publish_both",\n'
                    '    "reconcile",\n'
                    '    "index"\n'
                    "  ],\n"
                    '  "publications": []\n'
                    "}\n"
                ),
            },
            "https_s3_located": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bdb9fffc15d5c5e004ae793175b90ba1c00d90ae",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "target_id": "example-target",\n'
                    '  "handoff_sha256": "f93f54fe47a453b0afbac97a08fc32da5990d40f1da'
                    '301a066b0dc9f0befd0b3",\n'
                    '  "source_mode": "https",\n'
                    '  "handoff": "<scratch>/handoff.json",\n'
                    '  "registry_root": null,\n'
                    '  "data_root": "<scratch>/curated",\n'
                    '  "raw_storage": {\n'
                    '    "backend": "s3",\n'
                    '    "bucket": "example-bucket",\n'
                    '    "key_prefix": "example/raw",\n'
                    '    "endpoint_url": "https://storage.example.invalid",\n'
                    '    "region": "auto"\n'
                    "  },\n"
                    '  "reuse_verified": false,\n'
                    '  "timeouts_ms": {\n'
                    '    "statement": 30000,\n'
                    '    "lock": 5000\n'
                    "  },\n"
                    '  "attempts": {\n'
                    '    "geography_year": "6c049d56-1707-5e34-940f-b79f52d8bcea",\n'
                    '    "local_authority_yoy": "538c2aca-70b1-5ad8-b3cb-3ea7427b112e"\n'
                    "  },\n"
                    '  "actions": [\n'
                    '    "verify_service",\n'
                    '    "ingest",\n'
                    '    "curate",\n'
                    '    "publish_both",\n'
                    '    "reconcile",\n'
                    '    "index"\n'
                    "  ],\n"
                    '  "publications": []\n'
                    "}\n"
                ),
            },
        },
        "refusals": {
            "bad_attempt": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "bad_target": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "checkout_reuse": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "data_in_checkout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "local_and_s3": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "long_lock_timeout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "missing_handoff": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "no_storage": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "no_target": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "no_timeout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "objects_in_checkout": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "other_commit": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "other_dataset": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "other_source": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "s3_settings_local": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "short_commit": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
            "unknown_flag": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "status": "failed",\n'
                    '  "publications": [],\n'
                    '  "error": "Preflight or execution failed; inspect '
                    'configuration and durable receipts."\n'
                    "}\n"
                ),
            },
        },
    },
    "writer": {
        "cannot_read": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
            ],
            "outcome": (
                "DeploymentError: Production ONS writer privileges differ from the contract."
            ),
        },
        "cannot_update": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
            ],
            "outcome": (
                "DeploymentError: Production ONS writer privileges differ from the contract."
            ),
        },
        "creates_in_database": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
            ],
            "outcome": "DeploymentError: Use a dedicated non-elevated production ONS writer.",
        },
        "creates_in_schema": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
            ],
            "outcome": "DeploymentError: Use a dedicated non-elevated production ONS writer.",
        },
        "deletes": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
            ],
            "outcome": (
                "DeploymentError: Production ONS writer privileges differ from the contract."
            ),
        },
        "elevated": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
            ],
            "outcome": "DeploymentError: Use a dedicated non-elevated production ONS writer.",
        },
        "inserts_migration_columns": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
            ],
            "outcome": "DeploymentError: Production writer must not insert migration history.",
        },
        "inserts_migrations": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
            ],
            "outcome": (
                "DeploymentError: Production ONS writer privileges differ from the contract."
            ),
        },
        "least_privilege": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
            ],
            "outcome": None,
        },
        "no_role": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
            ],
            "outcome": "DeploymentError: Use a dedicated non-elevated production ONS writer.",
        },
        "no_table_column_updates": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege('dpl_curated.schema_migrations','INSERT')",
                    None,
                ],
            ],
            "outcome": None,
        },
        "not_a_writer": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
            ],
            "outcome": "DeploymentError: Use a dedicated non-elevated production ONS writer.",
        },
        "references": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
            ],
            "outcome": (
                "DeploymentError: Production ONS writer privileges differ from the contract."
            ),
        },
        "updates_migration_columns": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.schema_migrations",
                    ],
                ],
            ],
            "outcome": "DeploymentError: Production writer must not change acceptance metadata.",
        },
        "updates_publication_columns": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "dpl_curated.publications",
                    ],
                ],
            ],
            "outcome": "DeploymentError: Production writer must not change acceptance metadata.",
        },
        "updates_publications": {
            "calls": [
                [
                    "writer",
                    "execute",
                    "sha256:af162920ae427703bf5929d016d9b62e8bb9643c7e60521d1b843061713481a1",
                    None,
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "SELECT has_any_column_privilege(%s,'UPDATE')",
                    [
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "writer",
                    "execute",
                    "sha256:5c19c96b1fade6dde2d85f3d00197366564828139dffec5435cc607802ccf28d",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
            ],
            "outcome": (
                "DeploymentError: Production ONS writer privileges differ from the contract."
            ),
        },
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    modules = SimpleNamespace(
        neon=neon,
        postgres_cli=postgres_cli,
        curation=curation,
        catalog=catalog,
        publish_plan=publish_plan,
        publish_sinks=publish_sinks,
        publish_reconcile=publish_reconcile,
        publish_evidence=publish_evidence,
        postgres_catalog=postgres_catalog,
        postgres_service=postgres_service,
        LocalBlobStore=LocalBlobStore,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
