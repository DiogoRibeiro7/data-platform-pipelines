"""Byte-equality with data-platform-lab for the P6-5b modules: ONS serving and releases.

The PostgreSQL catalogue's read-only statements and what it makes of their rows, the API's routes,
status codes and JSON bodies, the comparison reports that gate a release, the release store's
content-addressed events and active pointer, and the JSON and refusals of the ``ons-pay-serve``
and ``ons-pay-compare`` commands are read by the lab's tools, by monitors and by people. None of
them may change when the lab starts importing these modules from here. Every expected value below
was computed by running the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export, with
FastAPI 0.165.2, pydantic 2.14.4, DuckDB 2.0.1 and psycopg 3.3.9, on Python 3.13), and frozen
here. The scenario code is shared: it is the code that ran against the lab. Clocks and run
identifiers are fixed; PostgreSQL connections, and the server the serve command starts, are
recording stand-ins, never databases or sockets; requests go through FastAPI's in-process test
client; and every input is a neutral example. Paths under the scratch directory are given a
neutral name, since they differ per run and per platform.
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
import sys
import uuid
from collections.abc import Callable, Iterator
from dataclasses import fields, is_dataclass, replace
from datetime import UTC, date, datetime, timedelta, tzinfo
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Self

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.ons_pay import (
    api,
    catalog,
    compare,
    compare_cli,
    curation,
    postgres_catalog,
    publish_evidence,
    publish_plan,
    publish_reconcile,
    publish_sinks,
    release_store,
    serving_cli,
)

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# serving/postgres_catalog.py, api.py, cli.py, ons_pay_compare.py, ons_pay_compare_cli.py and
# release_store.py at SOURCE_COMMIT. ``scenarios`` takes ``modules``, the modules it drives in
# the roles the lab's play (``curation``, ``catalog``, ``publish_plan``, ``publish_sinks``,
# ``publish_reconcile`` and ``publish_evidence``, which prepare the published vintages, and
# ``postgres_catalog``, ``api``, ``serving_cli``, ``compare``, ``compare_cli`` and
# ``release_store``, and the ``LocalBlobStore`` class), and an empty scratch directory.

REGISTRY = "DiogoRibeiro7/data"
"""The public registry the ONS modules accept: its name is hashed into curation receipts."""
DATASET = "ons-gross-median-weekly-pay"
SOURCE_PATH = f"datasets/{DATASET}/raw/gross-median-weekly-pay.csv"
COMMIT_A = "a" * 40
COMMIT_B = "b" * 40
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
CANDIDATE_CSV = (
    PAY_CSV.replace("2022-04-01,100,Pounds,£,90,110,,", "2022-04-01,105,Pounds,£,90,110,,")
    .replace("2024-04-01,,Pounds,£,,,x,", "2024-04-01,140,Pounds,£,,,,")
    .replace(
        f"Area A,Local Authority District,{PAY},2025",
        f"Area Alpha,Local Authority District,{PAY},2025",
    )
    .replace("2022-04-01,200,Pounds,£,,,,", "2022-04-01,,Pounds,£,,,x,")
    .replace(f"B001,Area B,Local Authority District,{PAY},2024-04-01,220.5,Pounds,£,,,,\n", "")
    + f"C001,Area C,Local Authority District,{PAY},2025-04-01,330,Pounds,£,,,,\n"
)
"""The candidate vintage: one row added, one removed, a pay value revised, an area renamed, and
pay newly reported for one row and newly missing for another."""
START = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
"""The fixed clock's origin; its first reading is one second later."""
AT = START - timedelta(days=1)
"""When the example publication attempts start: attempt ``n`` ends ``n`` minutes later."""
DSN = "postgresql://example.invalid/example_db"
TARGET = "example-target"
IDENTITY = (True, True, False, False, False, False)
"""What the reader identity check reads for a least-privilege reader."""
PRIVILEGES = (True, False, False)
"""What each relation's privilege check reads for a least-privilege reader."""
TABLES = ("geography_year", "local_authority_yoy")
STRICT = {
    "max_added_rows": 0,
    "max_removed_rows": 0,
    "max_revised_rows": 0,
    "max_newly_missing_pay_rows": 0,
    "max_missing_pay_increase_pp": 0.0,
    "max_absolute_pay_revision_gbp": 0.0,
}
LOOSE = {
    "max_added_rows": 5,
    "max_removed_rows": 5,
    "max_revised_rows": 5,
    "max_newly_missing_pay_rows": 5,
    "max_missing_pay_increase_pp": 50.0,
    "max_absolute_pay_revision_gbp": 10.0,
}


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
    """Fixed clocks and identifiers in every module that reads them."""
    with contextlib.ExitStack() as stack:
        stack.enter_context(_patched(modules.curation, datetime=_Clock, uuid4=_Ids.uuid4))
        stack.enter_context(_patched(modules.release_store, datetime=_Clock))
        yield


class _PosixOs:
    """The ``os`` module, with the ``O_NOFOLLOW`` flag a host without it lacks."""

    O_NOFOLLOW = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(os, name)


@contextlib.contextmanager
def _posix(modules: Any) -> Iterator[None]:
    """Stand-ins, on a host without POSIX locks and directory handles, for those the release
    store and the evidence archive take before they write: a lock that always succeeds and a
    directory sync that does nothing. Neither changes what they write or read; on POSIX they
    run as they are."""
    if os.name == "posix":
        yield
        return
    lock = ModuleType("fcntl")
    vars(lock).update(LOCK_EX=2, LOCK_UN=8, flock=lambda descriptor, operation: None)
    saved = sys.modules.get("fcntl")
    sys.modules["fcntl"] = lock
    try:
        with contextlib.ExitStack() as stack:
            for module in (modules.publish_evidence, modules.release_store):
                stack.enter_context(
                    _patched(module, os=_PosixOs(), _sync_directory=lambda path: None)
                )
            yield
    finally:
        if saved is None:
            del sys.modules["fcntl"]
        else:
            sys.modules["fcntl"] = saved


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
    if isinstance(value, float) and value != value:
        return "float: nan"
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
        return json.loads(self.text(json.dumps(value, ensure_ascii=False)))


def _outcome(function: Callable[[], Any]) -> Any:
    """What ``function()`` returned, as JSON holds it, or the class and message of what it
    raised, followed by those of each cause the modules under test raised themselves."""
    try:
        return _plain(function())
    except Exception as error:
        text = f"{type(error).__name__}: {error}"
        cause = error.__cause__
        while cause is not None and type(cause).__module__.startswith("data_platform_"):
            text += f" <- {type(cause).__name__}: {cause}"
            cause = cause.__cause__
        return text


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


def _canonical(value: Any) -> bytes:
    """JSON as the release store writes it."""
    text = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return (text + "\n").encode("utf-8")


def _curated(
    modules: Any, scratch: Path, commit: str = COMMIT_A, text: str = PAY_CSV
) -> tuple[Path, Any]:
    """Curate the example CSV ``text``, as ingested from the registry at ``commit``, into
    ``scratch/curated``, as the lab's tests do; return that root and the vintage's key."""
    root = scratch / "curated"
    payload = text.encode("utf-8-sig")
    sha256 = _digest(payload)
    storage_key = f"canonical/{DATASET}/{sha256}/raw/gross-median-weekly-pay.csv"
    store = modules.LocalBlobStore(scratch / "objects" / commit[:8])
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
    path = scratch / f"ingestion-{commit}.json"
    path.write_bytes(json.dumps(receipt).encode("utf-8"))
    modules.curation.curate_ons_pay(input_receipt=path, store=store, output_root=root)
    return root, modules.catalog.VintageKey(1, commit, sha256)


def _pair(modules: Any, scratch: Path) -> tuple[Path, Any, Any]:
    """The baseline (``PAY_CSV`` at ``COMMIT_A``) and the candidate (``CANDIDATE_CSV`` at
    ``COMMIT_B``), curated under one root; return the root and both keys."""
    root, baseline = _curated(modules, scratch)
    _, candidate = _curated(modules, scratch, COMMIT_B, CANDIDATE_CSV)
    return root, baseline, candidate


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


_OPERATORS: dict[str, Callable[[Any, Any], bool]] = {
    "=": operator.eq,
    ">=": operator.ge,
    "<=": operator.le,
}


class _Reader:
    """A recording stand-in for the reader's psycopg connection. It answers the session's
    identity check with ``identity`` (no row if ``None``) and each privilege check with
    ``privileges``, the publication index from ``index`` (rows as the driver returns them), and
    SELECTs on the Gold tables from ``tables`` (rows by table and record ID) with the WHERE,
    ORDER BY, LIMIT and OFFSET they name. It records every call in ``calls``, statements longer
    than 100 characters as their SHA-256, and raises an ``OSError`` for a statement that starts
    with ``fail``."""

    def __init__(
        self,
        tables: dict[str, dict[str, dict[str, Any]]],
        index: list[tuple[Any, ...]],
        *,
        identity: tuple[bool, ...] | None = IDENTITY,
        privileges: tuple[bool, ...] = PRIVILEGES,
        fail: str = "",
    ) -> None:
        self.tables, self.index = tables, index
        self.identity, self.privileges, self.fail = identity, privileges, fail
        self.calls: list[Any] = []

    def __enter__(self) -> _Reader:
        self.calls.append(["enter"])
        return self

    def __exit__(self, *exc: object) -> None:
        self.calls.append(["exit"])

    def rollback(self) -> None:
        self.calls.append(["rollback"])

    def execute(self, query: str, params: Any = None) -> _Rows:
        self.calls.append(["execute", _detail(query), _plain(params)])
        if self.fail and query.startswith(self.fail):
            raise OSError("example query failure")
        if query.startswith("SET "):
            return _Rows([])
        if "FROM pg_catalog.pg_roles" in query:
            return _Rows([] if self.identity is None else [self.identity])
        if query.startswith("SELECT has_table_privilege"):
            return _Rows([self.privileges])
        if "FROM dpl_curated.publications" in query:
            dataset, target, *pins, limit = params
            rows = [
                row
                for row in self.index
                if (row[2], row[4]) == (dataset, target)
                and (not pins or [row[7], row[5], row[6]] == pins)
            ]
            rows.sort(key=lambda row: (row[7], row[5], row[6], row[3], row[0]))
            return _Rows(rows[:limit])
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


@contextlib.contextmanager
def _connect(reader: Any, *, error: Exception | None = None) -> Iterator[list[Any]]:
    """``psycopg.connect`` opens ``reader``, or raises ``error``; yields the connections asked
    for, as their address and options."""
    psycopg = importlib.import_module("psycopg")
    opened: list[Any] = []

    def connect(address: str, **options: Any) -> Any:
        opened.append([address, _plain(options)])
        if error is not None:
            raise error
        return reader

    with _patched(psycopg, connect=connect):
        yield opened


def _published(
    modules: Any, scratch: Path
) -> tuple[Path, list[Any], dict[str, dict[str, dict[str, Any]]], list[tuple[Any, ...]]]:
    """Both example vintages, curated, published to stand-in PostgreSQL tables and accepted for
    ``TARGET``, with evidence in the archive; the baseline's geography table twice, by equal
    attempts. Return the root, the keys, the tables' rows and the publication index's rows as
    the driver returns them."""
    root, baseline, candidate = _pair(modules, scratch)
    tables: dict[str, dict[str, dict[str, Any]]] = {table: {} for table in TABLES}
    index: list[tuple[Any, ...]] = []
    attempts = [(baseline, table) for table in TABLES]
    attempts += [(candidate, table) for table in TABLES] + [(baseline, TABLES[0])]
    for number, (key, table) in enumerate(attempts, start=1):
        plan = modules.publish_plan.plan_ons_pay_publishing(
            data_root=root, vintage=key, table=table, shape="relational"
        )
        sink = _Sink()
        receipt = modules.publish_sinks.publish_postgres(plan, sink)
        report = modules.publish_reconcile.reconcile_postgres(plan, _Reader({table: sink.rows}, []))
        ended = AT + timedelta(minutes=number)
        evidence = modules.publish_evidence._build(
            plan,
            sink="postgresql",
            attempt_id=str(uuid.UUID(int=number)),
            started_at=ended - timedelta(seconds=30),
            ended_at=ended,
            receipt=receipt,
            report=report,
            failure_code=None,
            target_id=TARGET,
        )
        directory = root / "manifests" / "ons_pay_publication"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"{evidence.record_sha256}.json").write_bytes(evidence.payload)
        tables[table].update(sink.rows)
        record = json.loads(evidence.payload)
        index.append(
            (
                evidence.record_sha256,
                uuid.UUID(record["run_id"]),
                modules.curation.DATASET_ID,
                table,
                TARGET,
                key.registry_commit,
                key.source_sha256,
                key.model_version,
                record["counts"]["source"],
                record["fingerprints"]["source_plan_sha256"],
                record["fingerprints"]["observed_sink_sha256"],
                datetime.fromisoformat(record["ended_at"]),
                f"manifests/ons_pay_publication/{evidence.record_sha256}.json",
            )
        )
    return root, [baseline, candidate], tables, index


def _drifted(
    tables: dict[str, dict[str, dict[str, Any]]], table: str, column: str, value: Any
) -> dict[str, dict[str, dict[str, Any]]]:
    """A copy of ``tables`` whose first ``table`` row of the baseline has ``column`` changed
    to ``value``."""
    drifted = copy.deepcopy(tables)
    rows = drifted[table]
    first = min(name for name, row in rows.items() if row["registry_commit"] == COMMIT_A)
    rows[first][column] = value
    return drifted


def _changed_row(row: tuple[Any, ...], position: int, value: Any) -> tuple[Any, ...]:
    return (*row[:position], value, *row[position + 1 :])


def _client(app: Any) -> Any:
    """FastAPI's test client for ``app``: requests run in process, never over a socket."""
    return importlib.import_module("fastapi.testclient").TestClient(app)


def _response(response: Any) -> dict[str, Any]:
    """A response's status and JSON body; a validation error's body as the location and type of
    each error, which name what was refused without the validator's wording or version."""
    body = response.json()
    if response.status_code == 422 and isinstance(body.get("detail"), list):
        body = {"detail": [[*error["loc"], error["type"]] for error in body["detail"]]}
    return {"status": response.status_code, "body": body}


def _pins(key: Any) -> dict[str, Any]:
    return {"registry_commit": key.registry_commit, "source_sha256": key.source_sha256}


def _tree(directory: Path, *, content: bool = False) -> dict[str, Any]:
    """Each file under ``directory``, by its POSIX path there: the SHA-256 of its bytes and,
    if ``content``, its JSON."""
    tree: dict[str, Any] = {}
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            data = path.read_bytes()
            entry: dict[str, Any] = {"sha256": _digest(data)}
            if content and path.suffix == ".json":
                entry["json"] = json.loads(data)
            tree[path.relative_to(directory).as_posix()] = entry
    return tree


def _compact(value: Any) -> Any:
    """``value`` with each comparison report in it as the SHA-256 of its JSON; the release
    events' files hold them in full."""
    if isinstance(value, dict):
        return {
            key: f"sha256:{_digest(json.dumps(item, sort_keys=True))}"
            if key == "comparison" and isinstance(item, dict)
            else _compact(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_compact(item) for item in value]
    return value


def compare_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    neutral = _Neutral(scratch)
    root, baseline, candidate = _pair(modules, scratch)
    key = modules.catalog.VintageKey
    compare = partial(modules.compare.compare_ons_pay_vintages, data_root=root)

    def compared(**options: Any) -> Any:
        return neutral.value(_outcome(lambda: compare(**options)))

    def report(**options: Any) -> Any:
        return compared(baseline=baseline, candidate=candidate, **options)

    def gates(**options: Any) -> Any:
        result = report(**options)
        if isinstance(result, str):
            return result
        return {"status": result["status"], "policy_checks": result["policy_checks"]}

    unknown = key(1, COMMIT_B, "f" * 64)
    results = {
        "report": report(),
        "report_to_dict": json.loads(
            json.dumps(compare(baseline=baseline, candidate=candidate).to_dict())
        )
        == _plain(compare(baseline=baseline, candidate=candidate)),
        "strict": gates(**STRICT),
        "loose": gates(**LOOSE),
        "one_limit": gates(max_revised_rows=3),
        "limits_at_the_edge": gates(
            max_added_rows=1,
            max_removed_rows=1,
            max_revised_rows=4,
            max_newly_missing_pay_rows=1,
            max_missing_pay_increase_pp=0.0,
            max_absolute_pay_revision_gbp=5.0,
        ),
        "reversed": compared(baseline=candidate, candidate=baseline, examples_per_change=1),
        "no_examples": report(examples_per_change=0)["examples"],
        "same_vintage": compared(baseline=baseline, candidate=baseline, **STRICT),
        "refusals": {
            "baseline_model": compared(
                baseline=key(2, COMMIT_A, baseline.source_sha256), candidate=candidate
            ),
            "candidate_commit": compared(
                baseline=baseline, candidate=key(1, "latest", candidate.source_sha256)
            ),
            "candidate_sha": compared(baseline=baseline, candidate=key(1, COMMIT_B, "F" * 64)),
            "unknown": compared(baseline=baseline, candidate=unknown),
            "negative": report(max_added_rows=-1),
            "boolean": report(max_removed_rows=True),
            "fraction": report(max_revised_rows=1.5),
            "nan": report(max_absolute_pay_revision_gbp=float("nan")),
            "infinite": report(max_absolute_pay_revision_gbp=float("inf")),
            "percent": report(max_missing_pay_increase_pp=100.5),
            "examples": report(examples_per_change=101),
            "examples_negative": report(examples_per_change=-1),
        },
    }
    vintage = modules.catalog.CuratedCatalog(root).get_vintage(baseline)
    with vintage.artifacts["observations"].path.open("ab") as artifact:
        artifact.write(b"\0")
    results["refusals"]["tampered"] = report()
    return results


def compare_cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    neutral = _Neutral(scratch)
    root, baseline, candidate = _pair(modules, scratch)

    def command(
        *options: str, pins: tuple[Any, Any] = (baseline, candidate), full: bool = False
    ) -> dict[str, Any]:
        """The command's status, stdout and the last line of its stderr; unless ``full``, its
        stdout as the SHA-256 of its text (the comparison scenarios hold the reports)."""
        argv = ["--data-root", str(root)]
        for name, key in zip(("baseline", "candidate"), pins, strict=True):
            argv += [f"--{name}-registry-commit", key.registry_commit]
            argv += [f"--{name}-source-sha256", key.source_sha256]
        result = _captured(lambda: modules.compare_cli.main([*argv, *options]), neutral)
        if result["stdout"] and not full:
            result["stdout"] = f"sha256:{_digest(result['stdout'])}"
        return result

    def limits(values: dict[str, Any]) -> list[str]:
        return [
            text
            for name, value in values.items()
            for text in (f"--{name.replace('_', '-')}", str(value))
        ]

    unknown = modules.catalog.VintageKey(1, COMMIT_B, "f" * 64)
    return {
        "pass": command(full=True),
        "strict": command(*limits(STRICT)),
        "loose": command(*limits(LOOSE), "--examples-per-change", "1"),
        "same_vintage": command(*limits(STRICT), pins=(baseline, baseline)),
        "model_version": command("--model-version", "1", "--examples-per-change", "0"),
        "refusals": {
            "no_pins": _captured(
                lambda: modules.compare_cli.main(["--data-root", str(root)]), neutral
            ),
            "unknown": command(pins=(baseline, unknown)),
            "bad_commit": command(
                pins=(baseline, modules.catalog.VintageKey(1, "latest", "0" * 64))
            ),
            "negative": command("--max-added-rows", "-1"),
            "percent": command("--max-missing-pay-increase-pp", "101"),
            "nan": command("--max-absolute-pay-revision-gbp", "nan"),
            "examples": command("--examples-per-change", "101"),
            "not_a_number": command("--max-revised-rows", "three"),
            "absent_root": _captured(
                lambda: modules.compare_cli.main(
                    [
                        "--data-root",
                        str(scratch / "absent"),
                        "--baseline-registry-commit",
                        COMMIT_A,
                        "--baseline-source-sha256",
                        baseline.source_sha256,
                        "--candidate-registry-commit",
                        COMMIT_B,
                        "--candidate-source-sha256",
                        candidate.source_sha256,
                    ]
                ),
                neutral,
            ),
        },
    }


class _NoReplace:
    """The ``os`` module a module uses, whose ``replace`` fails."""

    def __init__(self, module: Any) -> None:
        self.module = module

    def replace(self, *args: Any) -> None:
        raise OSError("example replace failure")

    def __getattr__(self, name: str) -> Any:
        return getattr(self.module, name)


def release_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    neutral = _Neutral(scratch)
    root, first, second = _pair(modules, scratch)
    store = modules.release_store.ReleaseStore(root)
    releases = root / "releases"

    def run(function: Callable[[], Any]) -> Any:
        return _compact(neutral.value(_outcome(function)))

    def state() -> Any:
        return run(store.status)

    def active() -> dict[str, Any]:
        return _response(_client(modules.api.create_app(root)).get("/v1/ons-pay/releases/active"))

    results: dict[str, Any] = {
        "empty_status": state(),
        "empty_history": run(store.history),
        "empty_active": active(),
        "bootstrap_preview": run(
            lambda: store.plan_activate(candidate=first, expected_generation=0, bootstrap=True)
        ),
        "before_bootstrap": {
            "without_bootstrap": run(
                lambda: store.plan_activate(candidate=first, expected_generation=0)
            ),
            "with_limits": run(
                lambda: store.plan_activate(
                    candidate=first, expected_generation=0, bootstrap=True, **STRICT
                )
            ),
            "stale": run(
                lambda: store.plan_activate(candidate=first, expected_generation=1, bootstrap=True)
            ),
            "negative": run(
                lambda: store.plan_activate(candidate=first, expected_generation=-1, bootstrap=True)
            ),
            "unknown": run(
                lambda: store.plan_activate(
                    candidate=modules.catalog.VintageKey(1, COMMIT_A, "f" * 64),
                    expected_generation=0,
                    bootstrap=True,
                )
            ),
            "blank_reason": run(
                lambda: store.activate(
                    candidate=first, expected_generation=0, bootstrap=True, reason="  "
                )
            ),
            "long_reason": run(
                lambda: store.activate(
                    candidate=first, expected_generation=0, bootstrap=True, reason="x" * 501
                )
            ),
            "rollback": run(lambda: store.plan_rollback(to_generation=1, expected_generation=0)),
            "written": releases.exists(),
        },
        "bootstrap": run(
            lambda: store.activate(
                candidate=first, expected_generation=0, bootstrap=True, reason="First release"
            )
        ),
        "bootstrap_files": _tree(releases / "ons-pay", content=True),
        "bootstrap_status": state(),
        "bootstrap_active": active(),
    }
    results["after_bootstrap"] = {
        "again": run(
            lambda: store.plan_activate(candidate=first, expected_generation=1, bootstrap=True)
        ),
        "already_active": run(
            lambda: store.plan_activate(candidate=first, expected_generation=1, **LOOSE)
        ),
        "no_limits": run(lambda: store.plan_activate(candidate=second, expected_generation=1)),
        "some_limits": run(
            lambda: store.plan_activate(
                candidate=second, expected_generation=1, max_added_rows=1, max_removed_rows=1
            )
        ),
        "stale": run(lambda: store.plan_activate(candidate=second, expected_generation=0, **LOOSE)),
        "rollback_to_active": run(
            lambda: store.plan_rollback(to_generation=1, expected_generation=1)
        ),
    }
    results["breach_preview"] = run(
        lambda: store.plan_activate(candidate=second, expected_generation=1, **STRICT)
    )
    results["breach"] = run(
        lambda: store.activate(
            candidate=second, expected_generation=1, reason="Too strict", **STRICT
        )
    )
    results["breach_files"] = _tree(releases / "ons-pay")
    results["promote_preview"] = run(
        lambda: store.plan_activate(candidate=second, expected_generation=1, **LOOSE)
    )
    results["promote"] = run(
        lambda: store.activate(candidate=second, expected_generation=1, reason="Approved", **LOOSE)
    )
    results["promote_files"] = _tree(releases / "ons-pay", content=True)
    results["promote_status"] = state()
    results["promote_active"] = active()
    results["rollback_refusals"] = {
        "same_generation": run(lambda: store.plan_rollback(to_generation=2, expected_generation=2)),
        "zero": run(lambda: store.plan_rollback(to_generation=0, expected_generation=2)),
        "stale": run(lambda: store.plan_rollback(to_generation=1, expected_generation=1)),
        "blank_reason": run(
            lambda: store.rollback(to_generation=1, expected_generation=2, reason="")
        ),
    }
    results["rollback_preview"] = run(
        lambda: store.plan_rollback(to_generation=1, expected_generation=2)
    )
    results["rollback"] = run(
        lambda: store.rollback(to_generation=1, expected_generation=2, reason="Revert")
    )
    results["rollback_files"] = _tree(releases / "ons-pay")
    results["rollback_pointer"] = json.loads((releases / "ons-pay" / "active.json").read_bytes())
    results["rollback_status"] = state()
    results["rollback_active"] = active()
    results["rollback_again"] = run(
        lambda: store.plan_rollback(to_generation=1, expected_generation=3)
    )
    with store.locked_history() as held:
        results["locked_history"] = run(lambda: held) == state()
    with _patched(modules.release_store, os=_NoReplace(modules.release_store.os)):
        results["pointer_failure"] = run(
            lambda: store.activate(candidate=second, expected_generation=3, reason="Again", **LOOSE)
        )
    results["pointer_failure_files"] = sorted(_tree(releases / "ons-pay"))
    results["pointer_failure_status"] = run(lambda: store.status().generation)

    good = (releases / "ons-pay" / "active.json").read_bytes()
    pointer = json.loads(good)
    events = sorted((releases / "ons-pay" / "events").glob("*.json"))

    def tampered(name: str, change: Callable[[Path], object]) -> dict[str, Any]:
        copy_root = scratch / "tampered" / name
        shutil.copytree(releases, copy_root / "releases")
        change(copy_root / "releases" / "ons-pay")
        tampered_store = modules.release_store.ReleaseStore(copy_root)
        app = modules.api.create_app(copy_root)
        return {
            "history": neutral.value(_outcome(tampered_store.history)),
            "active": _response(_client(app).get("/v1/ons-pay/releases/active")),
        }

    def write_pointer(**values: Any) -> Callable[[Path], object]:
        return lambda directory: (directory / "active.json").write_bytes(
            _canonical({**pointer, **values})
        )

    def events_file(directory: Path) -> None:
        shutil.rmtree(directory / "events")
        (directory / "events").write_bytes(b"")

    def rewrite_event(directory: Path, **values: Any) -> None:
        path = directory / "events" / f"{pointer['event_sha256']}.json"
        path.write_bytes(_canonical({**json.loads(path.read_bytes()), **values}))

    results["tampered"] = {
        "pointer_spacing": tampered(
            "pointer_spacing",
            lambda directory: (directory / "active.json").write_bytes(good.replace(b",", b", ")),
        ),
        "pointer_schema": tampered("pointer_schema", write_pointer(schema_version=2)),
        "pointer_fields": tampered("pointer_fields", write_pointer(note="extra")),
        "pointer_generation": tampered("pointer_generation", write_pointer(generation=2)),
        "pointer_zero": tampered("pointer_zero", write_pointer(generation=0)),
        "pointer_vintage": tampered(
            "pointer_vintage", write_pointer(active={**pointer["active"], "model_version": 2})
        ),
        "pointer_event": tampered("pointer_event", write_pointer(event_sha256="0" * 64)),
        "event_reason": tampered(
            "event_reason", partial(rewrite_event, reason="Changed after the fact")
        ),
        "event_missing": tampered(
            "event_missing", lambda directory: (directory / "events" / events[0].name).unlink()
        ),
        "pointer_missing": tampered(
            "pointer_missing", lambda directory: (directory / "active.json").unlink()
        ),
        "events_file": tampered("events_file", events_file),
    }
    return results


def postgres_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    neutral = _Neutral(scratch)
    root, (first, second), tables, index = _published(modules, scratch)
    catalog_class = modules.postgres_catalog.PostgresCatalog
    reader_catalog = catalog_class(root, dsn=DSN, target_id=TARGET)
    with _connect(_Reader(tables, index)):
        published = reader_catalog.get_vintage(first)

    def read(
        function: Callable[[Any], Any],
        *,
        reader: _Reader | None = None,
        error: Exception | None = None,
        calls: bool = True,
    ) -> dict[str, Any]:
        """What ``function(catalog)`` returned or raised, the connections it asked for, and
        its calls (or their SHA-256, unless ``calls``)."""
        reader = _Reader(tables, index) if reader is None else reader
        with _connect(reader, error=error) as opened:
            outcome = neutral.value(_outcome(lambda: function(reader_catalog)))
        recorded = reader.calls if calls else _digest(json.dumps(reader.calls, sort_keys=True))
        return {"outcome": outcome, "connect": opened, "calls": recorded}

    def refused(function: Callable[[Any], Any], **options: Any) -> dict[str, Any]:
        result = read(function, **options)
        return {**result, "calls": len(result["calls"])}

    def without(position: int, value: Any) -> list[tuple[Any, ...]]:
        """The index with its first row's field at ``position`` changed to ``value``."""
        return [_changed_row(index[0], position, value), *index[1:]]

    drifted = _drifted(tables, "geography_year", "areas_total", 99)
    key = modules.catalog.VintageKey
    page = {"geography": None, "pay_year": None, "limit": 10, "offset": 0}
    return {
        "construction": {
            "inert": read(lambda catalog: catalog_class(root, dsn=DSN, target_id=TARGET).target_id),
            "empty_dsn": _outcome(lambda: catalog_class(root, dsn="", target_id=TARGET)),
            "blank_dsn": _outcome(lambda: catalog_class(root, dsn=" \n", target_id=TARGET)),
            "target": _outcome(lambda: catalog_class(root, dsn=DSN, target_id="Example Target")),
        },
        "list_vintages": read(lambda catalog: catalog.list_vintages()),
        "get_vintage": read(lambda catalog: catalog.get_vintage(second), calls=False),
        "verify_vintage": read(lambda catalog: catalog.verify_vintage(first)),
        "verify_candidate": read(lambda catalog: catalog.verify_vintage(second), calls=False),
        "geography_year": read(
            lambda catalog: catalog.geography_year(
                published, geography="Local Authority District", pay_year=None, limit=2, offset=1
            )
        ),
        "geography_year_by_year": read(
            lambda catalog: catalog.geography_year(
                published, geography=None, pay_year=2024, limit=10, offset=0
            ),
            calls=False,
        ),
        "area_trend": read(
            lambda catalog: catalog.area_trend(
                published, area_code="A001", start_year=2023, end_year=None, limit=10, offset=0
            )
        ),
        "area_trend_range": read(
            lambda catalog: catalog.area_trend(
                published, area_code="B001", start_year=2022, end_year=2024, limit=1, offset=1
            ),
            calls=False,
        ),
        "area_trend_unknown": read(
            lambda catalog: catalog.area_trend(
                published, area_code="Z999", start_year=None, end_year=None, limit=5, offset=0
            ),
            calls=False,
        ),
        "before_connecting": {
            "model": refused(lambda catalog: catalog.get_vintage(key(2, COMMIT_A, "0" * 64))),
            "commit": refused(lambda catalog: catalog.verify_vintage(key(1, "a" * 39, "0" * 64))),
            "limit_zero": refused(
                lambda catalog: catalog.geography_year(published, **{**page, "limit": 0})
            ),
            "limit_over": refused(
                lambda catalog: catalog.geography_year(published, **{**page, "limit": 101})
            ),
            "limit_boolean": refused(
                lambda catalog: catalog.geography_year(published, **{**page, "limit": True})
            ),
            "offset_over": refused(
                lambda catalog: catalog.geography_year(published, **{**page, "offset": 100_001})
            ),
            "year": refused(
                lambda catalog: catalog.geography_year(published, **{**page, "pay_year": 1899})
            ),
            "geography": refused(
                lambda catalog: catalog.geography_year(published, **{**page, "geography": ""})
            ),
            "area_code": refused(
                lambda catalog: catalog.area_trend(
                    published, area_code="1AB", start_year=None, end_year=None, limit=5, offset=0
                )
            ),
            "year_range": refused(
                lambda catalog: catalog.area_trend(
                    published, area_code="A001", start_year=2025, end_year=2022, limit=5, offset=0
                )
            ),
        },
        "identity_superuser": read(
            lambda catalog: catalog.list_vintages(),
            reader=_Reader(tables, index, identity=(False, True, False, False, False, False)),
        ),
        "identity_writer": refused(
            lambda catalog: catalog.list_vintages(),
            reader=_Reader(tables, index, identity=(True, True, True, False, False, False)),
        ),
        "identity_not_reader": refused(
            lambda catalog: catalog.list_vintages(),
            reader=_Reader(tables, index, identity=(True, False, False, False, False, False)),
        ),
        "identity_missing": refused(
            lambda catalog: catalog.list_vintages(), reader=_Reader(tables, index, identity=None)
        ),
        "privileges": read(
            lambda catalog: catalog.list_vintages(),
            reader=_Reader(tables, index, privileges=(True, True, False)),
        ),
        "column_privileges": refused(
            lambda catalog: catalog.list_vintages(),
            reader=_Reader(tables, index, privileges=(True, False, True)),
        ),
        "unknown_vintage": refused(lambda catalog: catalog.get_vintage(key(1, COMMIT_A, "f" * 64))),
        "no_publications": refused(
            lambda catalog: catalog.list_vintages(), reader=_Reader(tables, [])
        ),
        "one_table": refused(
            lambda catalog: catalog.get_vintage(first),
            reader=_Reader(tables, [row for row in index if row[3] == "geography_year"]),
        ),
        "index_bound": refused(
            lambda catalog: catalog.list_vintages(), reader=_Reader(tables, [index[0]] * 1001)
        ),
        "index_pin": refused(
            lambda catalog: catalog.list_vintages(),
            reader=_Reader(tables, without(5, "latest")),
        ),
        "contradictions": {
            name: refused(
                lambda catalog: catalog.get_vintage(first),
                reader=_Reader(tables, without(position, value)),
            )
            for name, position, value in (
                ("evidence", 0, "0" * 64),
                ("attempt", 1, uuid.UUID(int=99)),
                ("records", 8, index[0][8] + 1),
                ("plan", 9, "0" * 64),
                ("snapshot", 10, "0" * 64),
                ("published_at", 11, index[0][11] + timedelta(seconds=1)),
                ("path", 12, "manifests/other.json"),
            )
        },
        "driver_failure": refused(
            lambda catalog: catalog.list_vintages(),
            error=OSError("example failure, password=example-secret"),
        ),
        "query_failure": read(
            lambda catalog: catalog.geography_year(published, **page),
            reader=_Reader(tables, index, fail="SELECT count(*)"),
        ),
        "drift_verify": refused(
            lambda catalog: catalog.verify_vintage(first), reader=_Reader(drifted, index)
        ),
        "drift_page": refused(
            lambda catalog: catalog.geography_year(published, **page),
            reader=_Reader(drifted, index),
        ),
        "drift_other_table": refused(
            lambda catalog: catalog.area_trend(
                published, area_code="A001", start_year=None, end_year=None, limit=5, offset=0
            ),
            reader=_Reader(drifted, index),
        ),
        "metadata_changed": refused(
            lambda catalog: catalog.geography_year(
                replace(published, citation="Changed citation"), **page
            )
        ),
    }


def api_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    root, first, second = _pair(modules, scratch)
    client = _client(modules.api.create_app(root))

    def get(path: str, **params: Any) -> dict[str, Any]:
        return _response(client.get(path, params=params))

    geography, trend = "/v1/ons-pay/geography-year", "/v1/ons-pay/areas/A001/trend"
    results: dict[str, Any] = {
        "health": get("/health"),
        "openapi": get("/openapi.json"),
        "vintages": get("/v1/ons-pay/vintages"),
        "empty_vintages": _response(
            _client(modules.api.create_app(scratch / "uncreated")).get("/v1/ons-pay/vintages")
        ),
        "release_absent": get("/v1/ons-pay/releases/active"),
        "geography_year": get(geography, **_pins(first)),
        "geography_year_page": get(
            geography, **_pins(first), geography="Local Authority District", limit=2, offset=2
        ),
        "geography_year_by_year": get(geography, **_pins(first), pay_year=2024),
        "geography_year_candidate": get(geography, **_pins(second), geography="Region"),
        "geography_year_beyond": get(geography, **_pins(first), offset=100),
        "area_trend": get(trend, **_pins(first)),
        "area_trend_candidate": get(trend, **_pins(second), start_year=2024, end_year=2025),
        "area_trend_page": get(
            "/v1/ons-pay/areas/B001/trend", **_pins(first), start_year=2024, limit=1
        ),
        "area_trend_unknown": get("/v1/ons-pay/areas/Z999/trend", **_pins(first)),
        "not_found": get(geography, registry_commit=COMMIT_A, source_sha256="f" * 64),
        "not_found_trend": get(trend, registry_commit=COMMIT_B, source_sha256="f" * 64),
        "invalid": {
            "no_pins": get(geography),
            "commit": get(geography, **{**_pins(first), "registry_commit": "x"}),
            "sha": get(geography, **{**_pins(first), "source_sha256": "F" * 64}),
            "model": get(geography, **_pins(first), model_version=2),
            "limit": get(geography, **_pins(first), limit=101),
            "limit_zero": get(geography, **_pins(first), limit=0),
            "offset": get(geography, **_pins(first), offset=-1),
            "offset_over": get(geography, **_pins(first), offset=100_001),
            "year": get(geography, **_pins(first), pay_year=1800),
            "year_text": get(geography, **_pins(first), pay_year="soon"),
            "geography": get(geography, **_pins(first), geography="x" * 101),
            "geography_empty": get(geography, **_pins(first), geography=""),
            "year_range": get(trend, **_pins(first), start_year=2025, end_year=2022),
            "start_year": get(trend, **_pins(first), start_year=1800),
            "area_code": get("/v1/ons-pay/areas/A001%27/trend", **_pins(first)),
            "area_code_long": get(f"/v1/ons-pay/areas/A{'1' * 16}/trend", **_pins(first)),
        },
        "configuration": {
            "postgresql_without_settings": _outcome(
                lambda: modules.api.create_app(root, backend="postgresql")
            ),
            "postgresql_without_target": _outcome(
                lambda: modules.api.create_app(root, backend="postgresql", postgres_dsn=DSN)
            ),
            "postgresql_empty_dsn": _outcome(
                lambda: modules.api.create_app(
                    root, backend="postgresql", postgres_dsn="", target_id=TARGET
                )
            ),
            "postgresql_bad_target": _outcome(
                lambda: modules.api.create_app(
                    root, backend="postgresql", postgres_dsn=DSN, target_id="Bad Target"
                )
            ),
            "parquet_with_dsn": _outcome(
                lambda: modules.api.create_app(root, backend="parquet", postgres_dsn=DSN)
            ),
            "parquet_with_target": _outcome(lambda: modules.api.create_app(root, target_id=TARGET)),
            "unknown_backend": _outcome(lambda: modules.api.create_app(root, backend="mysql")),
        },
    }
    vintage = modules.catalog.CuratedCatalog(root).get_vintage(first)
    with vintage.artifacts["observations"].path.open("ab") as artifact:
        artifact.write(b"\0")
    results["integrity_failure"] = {
        "vintages": get("/v1/ons-pay/vintages"),
        "geography_year": get(geography, **_pins(first)),
        "candidate": get(geography, **_pins(second), limit=1),
    }
    return results


def api_postgresql_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    root, (first, second), tables, index = _published(modules, scratch)
    app = modules.api.create_app(root, backend="postgresql", postgres_dsn=DSN, target_id=TARGET)
    client = _client(app)
    parquet = _client(modules.api.create_app(root)).get("/openapi.json").json()

    def get(
        path: str,
        *,
        reader: _Reader | None = None,
        error: Exception | None = None,
        **params: Any,
    ) -> dict[str, Any]:
        """A response and the connections the request opened."""
        reader = _Reader(tables, index) if reader is None else reader
        with _connect(reader, error=error) as opened:
            response = _response(client.get(path, params=params))
        return {**response, "connections": len(opened)}

    geography, trend = "/v1/ons-pay/geography-year", "/v1/ons-pay/areas/A001/trend"
    drifted = _drifted(tables, "local_authority_yoy", "weekly_pay_gbp", 1.0)
    results: dict[str, Any] = {
        "health": get("/health"),
        "openapi_as_parquet": get("/openapi.json")["body"] == parquet,
        "vintages": get("/v1/ons-pay/vintages"),
        "geography_year": get(geography, **_pins(first), limit=2),
        "geography_year_candidate": get(geography, **_pins(second), pay_year=2024),
        "area_trend": get(trend, **_pins(first)),
        "area_trend_candidate": get("/v1/ons-pay/areas/C001/trend", **_pins(second)),
        "not_found": get(geography, registry_commit=COMMIT_A, source_sha256="f" * 64),
        "invalid": get(geography, **_pins(first), limit=101),
        "year_range": get(trend, **_pins(first), start_year=2025, end_year=2022),
        "driver_failure": get(
            "/v1/ons-pay/vintages", error=OSError("example failure, password=example-secret")
        ),
        "reader_identity": get(
            geography,
            reader=_Reader(tables, index, identity=(True, True, True, False, False, False)),
            **_pins(first),
        ),
        "contradiction": get(
            "/v1/ons-pay/vintages",
            reader=_Reader(tables, [_changed_row(index[0], 0, "0" * 64), *index[1:]]),
        ),
        "drift": get(trend, reader=_Reader(drifted, index), **_pins(first)),
        "release_absent": get("/v1/ons-pay/releases/active"),
    }
    store = modules.release_store.ReleaseStore(root)
    store.activate(candidate=first, expected_generation=0, bootstrap=True, reason="First release")
    results["release_active"] = get("/v1/ons-pay/releases/active")
    results["release_driver_failure"] = get(
        "/v1/ons-pay/releases/active", error=OSError("example failure")
    )
    return results


@contextlib.contextmanager
def _environment(**values: str | None) -> Iterator[None]:
    """Environment variables set to ``values``, or unset where ``None``."""

    def apply(items: dict[str, str | None]) -> None:
        for name, value in items.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    saved = {name: os.environ.get(name) for name in values}
    apply(values)
    try:
        yield
    finally:
        apply(saved)


@contextlib.contextmanager
def _server(modules: Any, calls: list[Any], *, missing: str = "") -> Iterator[None]:
    """The serve command's imports, recorded in ``calls`` by the last part of their name: the
    API's ``create_app`` and uvicorn's ``run`` record their arguments, and the import whose name
    ends in ``missing`` raises ``ModuleNotFoundError``."""

    def create_app(data_root: Path, **settings: Any) -> str:
        calls.append(["create_app", _plain(data_root), _plain(settings)])
        return "example-app"

    def run(app: Any, **options: Any) -> None:
        calls.append(["run", app, _plain(options)])

    def import_module(name: str) -> Any:
        short = name.rsplit(".", 1)[-1]
        calls.append(["import_module", short])
        if short == missing:
            raise ModuleNotFoundError(name)
        return SimpleNamespace(create_app=create_app, run=run)

    with _patched(modules.serving_cli, import_module=import_module):
        yield


def serve_cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    neutral = _Neutral(scratch)

    def serve(*argv: str, environ: str | None = None, missing: str = "") -> dict[str, Any]:
        calls: list[Any] = []
        with (
            _environment(ONS_PAY_POSTGRES_READER_DSN=environ),
            _server(modules, calls, missing=missing),
        ):
            result = _captured(lambda: modules.serving_cli.main(list(argv)), neutral)
        return {**result, "calls": neutral.value(calls)}

    def reader_file(name: str, content: bytes) -> str:
        path = scratch / name
        path.write_bytes(content)
        path.chmod(0o600)
        return str(path)

    postgresql = ("--backend", "postgresql", "--target-id", TARGET)
    valid = reader_file(
        "reader.env",
        b"# Reader only\n\nONS_PAY_POSTGRES_READER_DSN=" + json.dumps(DSN).encode() + b"\n",
    )
    (scratch / "directory.env").mkdir()
    return {
        "defaults": serve(),
        "parquet": serve(
            "--data-root", str(scratch / "curated"), "--host", "0.0.0.0", "--port", "9000"
        ),
        "postgresql": serve(*postgresql, environ=DSN),
        "postgresql_localhost": serve(
            *postgresql, "--host", "localhost", "--port", "1", environ=DSN
        ),
        "postgresql_ipv6": serve(*postgresql, "--host", "::1", "--port", "65535", environ=DSN),
        "reader_file": serve(*postgresql, "--reader-env-file", valid),
        "missing_extra": serve(missing="uvicorn"),
        "missing_api": serve(*postgresql, environ=DSN, missing="api"),
        "refusals": {
            "port_zero": serve("--port", "0"),
            "port_over": serve("--port", "65536"),
            "port_text": serve("--port", "http"),
            "network_host": serve(*postgresql, "--host", "0.0.0.0", environ=DSN),
            "ipv6_any": serve(*postgresql, "--host", "::", environ=DSN),
            "remote_host": serve(*postgresql, "--host", "remote.example", environ=DSN),
            "no_target": serve("--backend", "postgresql", environ=DSN),
            "bad_target": serve(
                "--backend", "postgresql", "--target-id", "Bad Target", environ=DSN
            ),
            "no_dsn": serve(*postgresql),
            "blank_dsn": serve(*postgresql, environ=" "),
            "both_sources": serve(*postgresql, "--reader-env-file", valid, environ=DSN),
            "empty_both_sources": serve(*postgresql, "--reader-env-file", valid, environ=""),
            "target_for_parquet": serve("--target-id", TARGET),
            "reader_file_for_parquet": serve("--reader-env-file", valid),
            "absent_reader_file": serve(
                *postgresql, "--reader-env-file", str(scratch / "absent.env")
            ),
            "directory_reader_file": serve(
                *postgresql, "--reader-env-file", str(scratch / "directory.env")
            ),
            "reader_files": {
                name: serve(*postgresql, "--reader-env-file", reader_file(f"{name}.env", content))
                for name, content in (
                    ("empty", b""),
                    ("other_name", b'DATABASE_URL="example"'),
                    ("unquoted", b"ONS_PAY_POSTGRES_READER_DSN=example"),
                    ("single_quoted", b"ONS_PAY_POSTGRES_READER_DSN='example'"),
                    ("exported", b'export ONS_PAY_POSTGRES_READER_DSN="example"'),
                    ("trailing", b'ONS_PAY_POSTGRES_READER_DSN="example" # note'),
                    (
                        "two",
                        b'ONS_PAY_POSTGRES_READER_DSN="one"\nONS_PAY_POSTGRES_READER_DSN="two"',
                    ),
                    ("null", b"ONS_PAY_POSTGRES_READER_DSN=null"),
                    ("number", b"ONS_PAY_POSTGRES_READER_DSN=42"),
                    ("blank", b'ONS_PAY_POSTGRES_READER_DSN="   "'),
                    ("nul", b'ONS_PAY_POSTGRES_READER_DSN="\\u0000"'),
                    ("not_utf8", b"\xffexample"),
                    ("large", b"#" + b"x" * 65536),
                    ("nested", b"ONS_PAY_POSTGRES_READER_DSN=" + b"[" * 2000),
                )
            },
        },
    }


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own empty directory under ``scratch``, with the fixed
    clocks and identifiers started afresh."""
    results: dict[str, Any] = {}
    with _fixed(modules), _posix(modules):
        for name, scenario in (
            ("compare", compare_scenarios),
            ("compare_cli", compare_cli_scenarios),
            ("release", release_scenarios),
            ("postgres", postgres_scenarios),
            ("api", api_scenarios),
            ("api_postgresql", api_postgresql_scenarios),
            ("serve_cli", serve_cli_scenarios),
        ):
            directory = scratch / name
            directory.mkdir()
            _Clock.ticks = _Ids.calls = 0
            results[name] = scenario(modules, directory)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "api": {
        "area_trend": {
            "body": {
                "area_code": "A001",
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2022,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": None,
                        "reference_date": "2022-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 100.0,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2023,
                        "previous_weekly_pay_gbp": 100.0,
                        "previous_year": 2022,
                        "reference_date": "2023-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 110.0,
                        "yoy_nominal_pct": 10.000000000000009,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "reference_date": "2024-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": "x",
                        "weekly_pay_gbp": None,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": 2024,
                        "reference_date": "2025-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 4,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "area_trend_candidate": {
            "body": {
                "area_code": "A001",
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "reference_date": "2024-04-01",
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 140.0,
                        "yoy_nominal_pct": 27.27272727272727,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area Alpha",
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": 140.0,
                        "previous_year": 2024,
                        "reference_date": "2025-04-01",
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": -7.14285714285714,
                    },
                ],
                "total": 2,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "area_trend_page": {
            "body": {
                "area_code": "B001",
                "limit": 1,
                "offset": 0,
                "rows": [
                    {
                        "area_code": "B001",
                        "area_name": "Area B",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 200.0,
                        "previous_year": 2022,
                        "reference_date": "2024-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 220.5,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "area_trend_unknown": {
            "body": {
                "area_code": "Z999",
                "limit": 50,
                "offset": 0,
                "rows": [],
                "total": 0,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "configuration": {
            "parquet_with_dsn": "CatalogError: Invalid serving backend configuration",
            "parquet_with_target": "CatalogError: Invalid serving backend configuration",
            "postgresql_bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "postgresql_empty_dsn": "CatalogError: A dedicated PostgreSQL reader DSN is required",
            "postgresql_without_settings": (
                "CatalogError: PostgreSQL serving requires a reader DSN and target ID"
            ),
            "postgresql_without_target": (
                "CatalogError: PostgreSQL serving requires a reader DSN and target ID"
            ),
            "unknown_backend": "CatalogError: Invalid serving backend configuration",
        },
        "empty_vintages": {
            "body": {
                "vintages": [],
            },
            "status": 200,
        },
        "geography_year": {
            "body": {
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 2,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 200.0,
                        "median_area_weekly_pay_gbp": 150.0,
                        "min_area_weekly_pay_gbp": 100.0,
                        "pay_year": 2022,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 110.0,
                        "median_area_weekly_pay_gbp": 110.0,
                        "min_area_weekly_pay_gbp": 110.0,
                        "pay_year": 2023,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 220.5,
                        "median_area_weekly_pay_gbp": 220.5,
                        "min_area_weekly_pay_gbp": 220.5,
                        "pay_year": 2024,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 130.0,
                        "median_area_weekly_pay_gbp": 130.0,
                        "min_area_weekly_pay_gbp": 130.0,
                        "pay_year": 2025,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Region",
                        "max_area_weekly_pay_gbp": 500.0,
                        "median_area_weekly_pay_gbp": 500.0,
                        "min_area_weekly_pay_gbp": 500.0,
                        "pay_year": 2023,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "total": 5,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "geography_year_beyond": {
            "body": {
                "limit": 50,
                "offset": 100,
                "rows": [],
                "total": 5,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "geography_year_by_year": {
            "body": {
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 220.5,
                        "median_area_weekly_pay_gbp": 220.5,
                        "min_area_weekly_pay_gbp": 220.5,
                        "pay_year": 2024,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "total": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "geography_year_candidate": {
            "body": {
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Region",
                        "max_area_weekly_pay_gbp": 500.0,
                        "median_area_weekly_pay_gbp": 500.0,
                        "min_area_weekly_pay_gbp": 500.0,
                        "pay_year": 2023,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                ],
                "total": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "geography_year_page": {
            "body": {
                "limit": 2,
                "offset": 2,
                "rows": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 220.5,
                        "median_area_weekly_pay_gbp": 220.5,
                        "min_area_weekly_pay_gbp": 220.5,
                        "pay_year": 2024,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 130.0,
                        "median_area_weekly_pay_gbp": 130.0,
                        "min_area_weekly_pay_gbp": 130.0,
                        "pay_year": 2025,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "total": 4,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "health": {
            "body": {
                "status": "ok",
            },
            "status": 200,
        },
        "integrity_failure": {
            "candidate": {
                "body": {
                    "detail": "Curated data integrity failure",
                },
                "status": 503,
            },
            "geography_year": {
                "body": {
                    "detail": "Curated data integrity failure",
                },
                "status": 503,
            },
            "vintages": {
                "body": {
                    "detail": "Curated data integrity failure",
                },
                "status": 503,
            },
        },
        "invalid": {
            "area_code": {
                "body": {
                    "detail": [
                        [
                            "path",
                            "area_code",
                            "string_pattern_mismatch",
                        ],
                    ],
                },
                "status": 422,
            },
            "area_code_long": {
                "body": {
                    "detail": [
                        [
                            "path",
                            "area_code",
                            "string_pattern_mismatch",
                        ],
                    ],
                },
                "status": 422,
            },
            "commit": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "registry_commit",
                            "string_pattern_mismatch",
                        ],
                    ],
                },
                "status": 422,
            },
            "geography": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "geography",
                            "string_too_long",
                        ],
                    ],
                },
                "status": 422,
            },
            "geography_empty": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "geography",
                            "string_too_short",
                        ],
                    ],
                },
                "status": 422,
            },
            "limit": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "limit",
                            "less_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "limit_zero": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "limit",
                            "greater_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "model": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "model_version",
                            "less_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "no_pins": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "registry_commit",
                            "missing",
                        ],
                        [
                            "query",
                            "source_sha256",
                            "missing",
                        ],
                    ],
                },
                "status": 422,
            },
            "offset": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "offset",
                            "greater_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "offset_over": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "offset",
                            "less_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "sha": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "source_sha256",
                            "string_pattern_mismatch",
                        ],
                    ],
                },
                "status": 422,
            },
            "start_year": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "start_year",
                            "greater_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "year": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "pay_year",
                            "greater_than_equal",
                        ],
                    ],
                },
                "status": 422,
            },
            "year_range": {
                "body": {
                    "detail": "start_year must be <= end_year",
                },
                "status": 422,
            },
            "year_text": {
                "body": {
                    "detail": [
                        [
                            "query",
                            "pay_year",
                            "int_parsing",
                        ],
                    ],
                },
                "status": 422,
            },
        },
        "not_found": {
            "body": {
                "detail": "Requested vintage not found",
            },
            "status": 404,
        },
        "not_found_trend": {
            "body": {
                "detail": "Requested vintage not found",
            },
            "status": 404,
        },
        "openapi": {
            "body": {
                "components": {
                    "schemas": {
                        "ActiveReleaseResponse": {
                            "properties": {
                                "event_sha256": {
                                    "title": "Event Sha256",
                                    "type": "string",
                                },
                                "generation": {
                                    "title": "Generation",
                                    "type": "integer",
                                },
                                "vintage": {
                                    "anyOf": [
                                        {
                                            "$ref": (
                                                "#/components/schemas/PublishedVintageResponse"
                                            ),
                                        },
                                        {
                                            "$ref": "#/components/schemas/VintageResponse",
                                        },
                                    ],
                                    "title": "Vintage",
                                },
                            },
                            "required": [
                                "generation",
                                "event_sha256",
                                "vintage",
                            ],
                            "title": "ActiveReleaseResponse",
                            "type": "object",
                        },
                        "AreaTrendPage": {
                            "properties": {
                                "area_code": {
                                    "title": "Area Code",
                                    "type": "string",
                                },
                                "limit": {
                                    "title": "Limit",
                                    "type": "integer",
                                },
                                "offset": {
                                    "title": "Offset",
                                    "type": "integer",
                                },
                                "rows": {
                                    "items": {
                                        "$ref": "#/components/schemas/AreaTrendRow",
                                    },
                                    "title": "Rows",
                                    "type": "array",
                                },
                                "total": {
                                    "title": "Total",
                                    "type": "integer",
                                },
                                "vintage": {
                                    "anyOf": [
                                        {
                                            "$ref": (
                                                "#/components/schemas/PublishedVintageResponse"
                                            ),
                                        },
                                        {
                                            "$ref": "#/components/schemas/VintageResponse",
                                        },
                                    ],
                                    "title": "Vintage",
                                },
                            },
                            "required": [
                                "vintage",
                                "area_code",
                                "total",
                                "limit",
                                "offset",
                                "rows",
                            ],
                            "title": "AreaTrendPage",
                            "type": "object",
                        },
                        "AreaTrendRow": {
                            "additionalProperties": False,
                            "properties": {
                                "area_code": {
                                    "title": "Area Code",
                                    "type": "string",
                                },
                                "area_name": {
                                    "title": "Area Name",
                                    "type": "string",
                                },
                                "pay_year": {
                                    "title": "Pay Year",
                                    "type": "integer",
                                },
                                "previous_weekly_pay_gbp": {
                                    "anyOf": [
                                        {
                                            "type": "number",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Previous Weekly Pay Gbp",
                                },
                                "previous_year": {
                                    "anyOf": [
                                        {
                                            "type": "integer",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Previous Year",
                                },
                                "reference_date": {
                                    "format": "date",
                                    "title": "Reference Date",
                                    "type": "string",
                                },
                                "registry_commit": {
                                    "title": "Registry Commit",
                                    "type": "string",
                                },
                                "source_sha256": {
                                    "title": "Source Sha256",
                                    "type": "string",
                                },
                                "status_code": {
                                    "anyOf": [
                                        {
                                            "type": "string",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Status Code",
                                },
                                "weekly_pay_gbp": {
                                    "anyOf": [
                                        {
                                            "type": "number",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Weekly Pay Gbp",
                                },
                                "yoy_nominal_pct": {
                                    "anyOf": [
                                        {
                                            "type": "number",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Yoy Nominal Pct",
                                },
                            },
                            "required": [
                                "area_code",
                                "area_name",
                                "reference_date",
                                "pay_year",
                                "weekly_pay_gbp",
                                "status_code",
                                "previous_year",
                                "previous_weekly_pay_gbp",
                                "yoy_nominal_pct",
                                "source_sha256",
                                "registry_commit",
                            ],
                            "title": "AreaTrendRow",
                            "type": "object",
                        },
                        "GeographyYearPage": {
                            "properties": {
                                "limit": {
                                    "title": "Limit",
                                    "type": "integer",
                                },
                                "offset": {
                                    "title": "Offset",
                                    "type": "integer",
                                },
                                "rows": {
                                    "items": {
                                        "$ref": "#/components/schemas/GeographyYearRow",
                                    },
                                    "title": "Rows",
                                    "type": "array",
                                },
                                "total": {
                                    "title": "Total",
                                    "type": "integer",
                                },
                                "vintage": {
                                    "anyOf": [
                                        {
                                            "$ref": (
                                                "#/components/schemas/PublishedVintageResponse"
                                            ),
                                        },
                                        {
                                            "$ref": "#/components/schemas/VintageResponse",
                                        },
                                    ],
                                    "title": "Vintage",
                                },
                            },
                            "required": [
                                "vintage",
                                "total",
                                "limit",
                                "offset",
                                "rows",
                            ],
                            "title": "GeographyYearPage",
                            "type": "object",
                        },
                        "GeographyYearRow": {
                            "additionalProperties": False,
                            "properties": {
                                "areas_total": {
                                    "title": "Areas Total",
                                    "type": "integer",
                                },
                                "areas_with_pay": {
                                    "title": "Areas With Pay",
                                    "type": "integer",
                                },
                                "areas_without_pay": {
                                    "title": "Areas Without Pay",
                                    "type": "integer",
                                },
                                "geography": {
                                    "title": "Geography",
                                    "type": "string",
                                },
                                "max_area_weekly_pay_gbp": {
                                    "anyOf": [
                                        {
                                            "type": "number",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Max Area Weekly Pay Gbp",
                                },
                                "median_area_weekly_pay_gbp": {
                                    "anyOf": [
                                        {
                                            "type": "number",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Median Area Weekly Pay Gbp",
                                },
                                "min_area_weekly_pay_gbp": {
                                    "anyOf": [
                                        {
                                            "type": "number",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Min Area Weekly Pay Gbp",
                                },
                                "pay_year": {
                                    "title": "Pay Year",
                                    "type": "integer",
                                },
                                "registry_commit": {
                                    "title": "Registry Commit",
                                    "type": "string",
                                },
                                "source_sha256": {
                                    "title": "Source Sha256",
                                    "type": "string",
                                },
                            },
                            "required": [
                                "geography",
                                "pay_year",
                                "areas_total",
                                "areas_with_pay",
                                "areas_without_pay",
                                "min_area_weekly_pay_gbp",
                                "median_area_weekly_pay_gbp",
                                "max_area_weekly_pay_gbp",
                                "source_sha256",
                                "registry_commit",
                            ],
                            "title": "GeographyYearRow",
                            "type": "object",
                        },
                        "HTTPValidationError": {
                            "properties": {
                                "detail": {
                                    "items": {
                                        "$ref": "#/components/schemas/ValidationError",
                                    },
                                    "title": "Detail",
                                    "type": "array",
                                },
                            },
                            "title": "HTTPValidationError",
                            "type": "object",
                        },
                        "PublicationReferenceResponse": {
                            "properties": {
                                "accepted_at": {
                                    "title": "Accepted At",
                                    "type": "string",
                                },
                                "attempt_id": {
                                    "title": "Attempt Id",
                                    "type": "string",
                                },
                                "evidence_sha256": {
                                    "title": "Evidence Sha256",
                                    "type": "string",
                                },
                            },
                            "required": [
                                "attempt_id",
                                "evidence_sha256",
                                "accepted_at",
                            ],
                            "title": "PublicationReferenceResponse",
                            "type": "object",
                        },
                        "PublishedTableResponse": {
                            "properties": {
                                "evidence": {
                                    "items": {
                                        "$ref": (
                                            "#/components/schemas/PublicationReferenceResponse"
                                        ),
                                    },
                                    "title": "Evidence",
                                    "type": "array",
                                },
                                "first_year": {
                                    "anyOf": [
                                        {
                                            "type": "integer",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "First Year",
                                },
                                "grain": {
                                    "items": {
                                        "type": "string",
                                    },
                                    "title": "Grain",
                                    "type": "array",
                                },
                                "last_year": {
                                    "anyOf": [
                                        {
                                            "type": "integer",
                                        },
                                        {
                                            "type": "null",
                                        },
                                    ],
                                    "title": "Last Year",
                                },
                                "records_accepted": {
                                    "title": "Records Accepted",
                                    "type": "integer",
                                },
                                "sink_snapshot_sha256": {
                                    "title": "Sink Snapshot Sha256",
                                    "type": "string",
                                },
                                "source_plan_sha256": {
                                    "title": "Source Plan Sha256",
                                    "type": "string",
                                },
                                "table": {
                                    "enum": [
                                        "geography_year",
                                        "local_authority_yoy",
                                    ],
                                    "title": "Table",
                                    "type": "string",
                                },
                            },
                            "required": [
                                "table",
                                "grain",
                                "first_year",
                                "last_year",
                                "records_accepted",
                                "source_plan_sha256",
                                "sink_snapshot_sha256",
                                "evidence",
                            ],
                            "title": "PublishedTableResponse",
                            "type": "object",
                        },
                        "PublishedVintageResponse": {
                            "properties": {
                                "citation": {
                                    "title": "Citation",
                                    "type": "string",
                                },
                                "dataset_id": {
                                    "title": "Dataset Id",
                                    "type": "string",
                                },
                                "license_name": {
                                    "title": "License Name",
                                    "type": "string",
                                },
                                "license_url": {
                                    "title": "License Url",
                                    "type": "string",
                                },
                                "manifest_sha256": {
                                    "title": "Manifest Sha256",
                                    "type": "string",
                                },
                                "model_version": {
                                    "title": "Model Version",
                                    "type": "integer",
                                },
                                "registry_commit": {
                                    "title": "Registry Commit",
                                    "type": "string",
                                },
                                "rows_with_pay": {
                                    "title": "Rows With Pay",
                                    "type": "integer",
                                },
                                "rows_without_pay": {
                                    "title": "Rows Without Pay",
                                    "type": "integer",
                                },
                                "source_publisher": {
                                    "title": "Source Publisher",
                                    "type": "string",
                                },
                                "source_retrieved_at": {
                                    "title": "Source Retrieved At",
                                    "type": "string",
                                },
                                "source_rows": {
                                    "title": "Source Rows",
                                    "type": "integer",
                                },
                                "source_sha256": {
                                    "title": "Source Sha256",
                                    "type": "string",
                                },
                                "source_snapshot": {
                                    "title": "Source Snapshot",
                                    "type": "string",
                                },
                                "source_url": {
                                    "title": "Source Url",
                                    "type": "string",
                                },
                                "tables": {
                                    "items": {
                                        "$ref": "#/components/schemas/PublishedTableResponse",
                                    },
                                    "title": "Tables",
                                    "type": "array",
                                },
                                "target_id": {
                                    "title": "Target Id",
                                    "type": "string",
                                },
                            },
                            "required": [
                                "model_version",
                                "registry_commit",
                                "source_sha256",
                                "manifest_sha256",
                                "source_rows",
                                "rows_with_pay",
                                "rows_without_pay",
                                "source_publisher",
                                "source_url",
                                "source_snapshot",
                                "source_retrieved_at",
                                "citation",
                                "license_name",
                                "license_url",
                                "dataset_id",
                                "target_id",
                                "tables",
                            ],
                            "title": "PublishedVintageResponse",
                            "type": "object",
                        },
                        "ValidationError": {
                            "properties": {
                                "ctx": {
                                    "title": "Context",
                                    "type": "object",
                                },
                                "input": {
                                    "title": "Input",
                                },
                                "loc": {
                                    "items": {
                                        "anyOf": [
                                            {
                                                "type": "string",
                                            },
                                            {
                                                "type": "integer",
                                            },
                                        ],
                                    },
                                    "title": "Location",
                                    "type": "array",
                                },
                                "msg": {
                                    "title": "Message",
                                    "type": "string",
                                },
                                "type": {
                                    "title": "Error Type",
                                    "type": "string",
                                },
                            },
                            "required": [
                                "loc",
                                "msg",
                                "type",
                            ],
                            "title": "ValidationError",
                            "type": "object",
                        },
                        "VintageResponse": {
                            "properties": {
                                "citation": {
                                    "title": "Citation",
                                    "type": "string",
                                },
                                "license_name": {
                                    "title": "License Name",
                                    "type": "string",
                                },
                                "license_url": {
                                    "title": "License Url",
                                    "type": "string",
                                },
                                "manifest_sha256": {
                                    "title": "Manifest Sha256",
                                    "type": "string",
                                },
                                "model_version": {
                                    "title": "Model Version",
                                    "type": "integer",
                                },
                                "registry_commit": {
                                    "title": "Registry Commit",
                                    "type": "string",
                                },
                                "rows_with_pay": {
                                    "title": "Rows With Pay",
                                    "type": "integer",
                                },
                                "rows_without_pay": {
                                    "title": "Rows Without Pay",
                                    "type": "integer",
                                },
                                "source_publisher": {
                                    "title": "Source Publisher",
                                    "type": "string",
                                },
                                "source_retrieved_at": {
                                    "title": "Source Retrieved At",
                                    "type": "string",
                                },
                                "source_rows": {
                                    "title": "Source Rows",
                                    "type": "integer",
                                },
                                "source_sha256": {
                                    "title": "Source Sha256",
                                    "type": "string",
                                },
                                "source_snapshot": {
                                    "title": "Source Snapshot",
                                    "type": "string",
                                },
                                "source_url": {
                                    "title": "Source Url",
                                    "type": "string",
                                },
                            },
                            "required": [
                                "model_version",
                                "registry_commit",
                                "source_sha256",
                                "manifest_sha256",
                                "source_rows",
                                "rows_with_pay",
                                "rows_without_pay",
                                "source_publisher",
                                "source_url",
                                "source_snapshot",
                                "source_retrieved_at",
                                "citation",
                                "license_name",
                                "license_url",
                            ],
                            "title": "VintageResponse",
                            "type": "object",
                        },
                        "VintagesResponse": {
                            "properties": {
                                "vintages": {
                                    "items": {
                                        "anyOf": [
                                            {
                                                "$ref": (
                                                    "#/components/schemas/PublishedVintageResponse"
                                                ),
                                            },
                                            {
                                                "$ref": "#/components/schemas/VintageResponse",
                                            },
                                        ],
                                    },
                                    "title": "Vintages",
                                    "type": "array",
                                },
                            },
                            "required": [
                                "vintages",
                            ],
                            "title": "VintagesResponse",
                            "type": "object",
                        },
                    },
                },
                "info": {
                    "description": (
                        "Read-only, supplier-neutral, SHA-pinned ONS pay analytical tables."
                    ),
                    "title": "Data Platform Lab — ONS pay serving",
                    "version": "1.0.0",
                },
                "openapi": "3.1.0",
                "paths": {
                    "/health": {
                        "get": {
                            "description": (
                                "Process liveness; never claims the curated dataset is healthy."
                            ),
                            "operationId": "health_health_get",
                            "responses": {
                                "200": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "additionalProperties": {
                                                    "type": "string",
                                                },
                                                "title": "Response Health Health Get",
                                                "type": "object",
                                            },
                                        },
                                    },
                                    "description": "Successful Response",
                                },
                            },
                            "summary": "Health",
                        },
                    },
                    "/v1/ons-pay/areas/{area_code}/trend": {
                        "get": {
                            "description": (
                                "Annual reported pay and strictly adjacent nominal YoY "
                                "for one area."
                            ),
                            "operationId": "area_trend_v1_ons_pay_areas__area_code__trend_get",
                            "parameters": [
                                {
                                    "in": "path",
                                    "name": "area_code",
                                    "required": True,
                                    "schema": {
                                        "pattern": "^[A-Za-z][A-Za-z0-9]{0,15}$",
                                        "title": "Area Code",
                                        "type": "string",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "registry_commit",
                                    "required": True,
                                    "schema": {
                                        "pattern": "^[0-9a-f]{40}$",
                                        "title": "Registry Commit",
                                        "type": "string",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "source_sha256",
                                    "required": True,
                                    "schema": {
                                        "pattern": "^[0-9a-f]{64}$",
                                        "title": "Source Sha256",
                                        "type": "string",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "model_version",
                                    "required": False,
                                    "schema": {
                                        "default": 1,
                                        "maximum": 1,
                                        "minimum": 1,
                                        "title": "Model Version",
                                        "type": "integer",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "start_year",
                                    "required": False,
                                    "schema": {
                                        "anyOf": [
                                            {
                                                "maximum": 2100,
                                                "minimum": 1900,
                                                "type": "integer",
                                            },
                                            {
                                                "type": "null",
                                            },
                                        ],
                                        "title": "Start Year",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "end_year",
                                    "required": False,
                                    "schema": {
                                        "anyOf": [
                                            {
                                                "maximum": 2100,
                                                "minimum": 1900,
                                                "type": "integer",
                                            },
                                            {
                                                "type": "null",
                                            },
                                        ],
                                        "title": "End Year",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "limit",
                                    "required": False,
                                    "schema": {
                                        "default": 50,
                                        "maximum": 100,
                                        "minimum": 1,
                                        "title": "Limit",
                                        "type": "integer",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "offset",
                                    "required": False,
                                    "schema": {
                                        "default": 0,
                                        "maximum": 100000,
                                        "minimum": 0,
                                        "title": "Offset",
                                        "type": "integer",
                                    },
                                },
                            ],
                            "responses": {
                                "200": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "$ref": "#/components/schemas/AreaTrendPage",
                                            },
                                        },
                                    },
                                    "description": "Successful Response",
                                },
                                "422": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "$ref": "#/components/schemas/HTTPValidationError",
                                            },
                                        },
                                    },
                                    "description": "Validation Error",
                                },
                            },
                            "summary": "Area Trend",
                        },
                    },
                    "/v1/ons-pay/geography-year": {
                        "get": {
                            "description": (
                                "Unweighted geography-type/year distribution of area pay values."
                            ),
                            "operationId": "geography_year_v1_ons_pay_geography_year_get",
                            "parameters": [
                                {
                                    "in": "query",
                                    "name": "registry_commit",
                                    "required": True,
                                    "schema": {
                                        "pattern": "^[0-9a-f]{40}$",
                                        "title": "Registry Commit",
                                        "type": "string",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "source_sha256",
                                    "required": True,
                                    "schema": {
                                        "pattern": "^[0-9a-f]{64}$",
                                        "title": "Source Sha256",
                                        "type": "string",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "model_version",
                                    "required": False,
                                    "schema": {
                                        "default": 1,
                                        "maximum": 1,
                                        "minimum": 1,
                                        "title": "Model Version",
                                        "type": "integer",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "geography",
                                    "required": False,
                                    "schema": {
                                        "anyOf": [
                                            {
                                                "maxLength": 100,
                                                "minLength": 1,
                                                "type": "string",
                                            },
                                            {
                                                "type": "null",
                                            },
                                        ],
                                        "title": "Geography",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "pay_year",
                                    "required": False,
                                    "schema": {
                                        "anyOf": [
                                            {
                                                "maximum": 2100,
                                                "minimum": 1900,
                                                "type": "integer",
                                            },
                                            {
                                                "type": "null",
                                            },
                                        ],
                                        "title": "Pay Year",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "limit",
                                    "required": False,
                                    "schema": {
                                        "default": 50,
                                        "maximum": 100,
                                        "minimum": 1,
                                        "title": "Limit",
                                        "type": "integer",
                                    },
                                },
                                {
                                    "in": "query",
                                    "name": "offset",
                                    "required": False,
                                    "schema": {
                                        "default": 0,
                                        "maximum": 100000,
                                        "minimum": 0,
                                        "title": "Offset",
                                        "type": "integer",
                                    },
                                },
                            ],
                            "responses": {
                                "200": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "$ref": "#/components/schemas/GeographyYearPage",
                                            },
                                        },
                                    },
                                    "description": "Successful Response",
                                },
                                "422": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "$ref": "#/components/schemas/HTTPValidationError",
                                            },
                                        },
                                    },
                                    "description": "Validation Error",
                                },
                            },
                            "summary": "Geography Year",
                        },
                    },
                    "/v1/ons-pay/releases/active": {
                        "get": {
                            "description": (
                                "Discover the manually activated pin; data queries still "
                                "require pins."
                            ),
                            "operationId": "active_release_v1_ons_pay_releases_active_get",
                            "responses": {
                                "200": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "$ref": (
                                                    "#/components/schemas/ActiveReleaseResponse"
                                                ),
                                            },
                                        },
                                    },
                                    "description": "Successful Response",
                                },
                            },
                            "summary": "Active Release",
                        },
                    },
                    "/v1/ons-pay/vintages": {
                        "get": {
                            "description": (
                                "List exact version/commit/source pins; no implicit "
                                "'latest' choice."
                            ),
                            "operationId": "vintages_v1_ons_pay_vintages_get",
                            "responses": {
                                "200": {
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "$ref": "#/components/schemas/VintagesResponse",
                                            },
                                        },
                                    },
                                    "description": "Successful Response",
                                },
                            },
                            "summary": "Vintages",
                        },
                    },
                },
            },
            "status": 200,
        },
        "release_absent": {
            "body": {
                "detail": "No manually activated release",
            },
            "status": 404,
        },
        "vintages": {
            "body": {
                "vintages": [
                    {
                        "citation": "ONS, Synthetic gross median weekly pay",
                        "license_name": "Open Government Licence v3.0",
                        "license_url": (
                            "https://www.nationalarchives.gov.uk/doc/open-government-lice"
                            "nce/version/3/"
                        ),
                        "manifest_sha256": (
                            "1111111111111111111111111111111111111111111111111111111111111111"
                        ),
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "rows_with_pay": 6,
                        "rows_without_pay": 1,
                        "source_publisher": "Office for National Statistics",
                        "source_retrieved_at": "2026-10-31",
                        "source_rows": 7,
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "source_snapshot": "synthetic-test",
                        "source_url": "https://example.org/ons",
                    },
                    {
                        "citation": "ONS, Synthetic gross median weekly pay",
                        "license_name": "Open Government Licence v3.0",
                        "license_url": (
                            "https://www.nationalarchives.gov.uk/doc/open-government-lice"
                            "nce/version/3/"
                        ),
                        "manifest_sha256": (
                            "1111111111111111111111111111111111111111111111111111111111111111"
                        ),
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "rows_with_pay": 6,
                        "rows_without_pay": 1,
                        "source_publisher": "Office for National Statistics",
                        "source_retrieved_at": "2026-10-31",
                        "source_rows": 7,
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                        "source_snapshot": "synthetic-test",
                        "source_url": "https://example.org/ons",
                    },
                ],
            },
            "status": 200,
        },
    },
    "api_postgresql": {
        "area_trend": {
            "body": {
                "area_code": "A001",
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2022,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": None,
                        "reference_date": "2022-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 100.0,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2023,
                        "previous_weekly_pay_gbp": 100.0,
                        "previous_year": 2022,
                        "reference_date": "2023-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 110.0,
                        "yoy_nominal_pct": 10.000000000000009,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "reference_date": "2024-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": "x",
                        "weekly_pay_gbp": None,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": 2024,
                        "reference_date": "2025-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 4,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:05:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000005",
                                    "evidence_sha256": (
                                        "0d7314082a0c6ec3950875746c4e892815766c7027c7bb78"
                                        "7273bb453c323e77"
                                    ),
                                },
                                {
                                    "accepted_at": "2026-12-06T12:01:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                                    "evidence_sha256": (
                                        "4cd6688c3a377e8fc95232fa98d3f0ac495a5de689bb786b"
                                        "69b0cee65a8c1616"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                            ),
                            "source_plan_sha256": (
                                "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:02:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000002",
                                    "evidence_sha256": (
                                        "ed385ee4dac2a56a91b0c7e011e0d5a8c148ef9f85249ffa"
                                        "7dc7ed7cd7f7c638"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                            ),
                            "source_plan_sha256": (
                                "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
            },
            "connections": 2,
            "status": 200,
        },
        "area_trend_candidate": {
            "body": {
                "area_code": "C001",
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "area_code": "C001",
                        "area_name": "Area C",
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": None,
                        "reference_date": "2025-04-01",
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 330.0,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:03:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000003",
                                    "evidence_sha256": (
                                        "4018cd6f724ac54e8029afe89be3908e6ec80a2264b35682"
                                        "7692b16bf3bd3bfe"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "de294bca3d6490afa9e365bcee88e4896ec3c24560269f1c7cda03562f092070"
                            ),
                            "source_plan_sha256": (
                                "f7a3bb8b2925fa2be5258e09c02c929b26ddd6133cf99371d7d1b9a755dcb096"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:04:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000004",
                                    "evidence_sha256": (
                                        "7b719ab7bc1d69ad178ba83a379687b57a6338ebaa849a13"
                                        "b70230cef0cc898e"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "1a54c7acaa01537b34c99751f566592ccb04f1d90cb5e4c94abbeac53c86b934"
                            ),
                            "source_plan_sha256": (
                                "3a2f8c499bc5feb6d70be75dc020e81fbd9182c61162981e46f65d75466d5a53"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
            },
            "connections": 2,
            "status": 200,
        },
        "contradiction": {
            "body": {
                "detail": "Curated data integrity failure",
            },
            "connections": 1,
            "status": 503,
        },
        "drift": {
            "body": {
                "detail": "Curated data integrity failure",
            },
            "connections": 2,
            "status": 503,
        },
        "driver_failure": {
            "body": {
                "detail": "Curated data integrity failure",
            },
            "connections": 1,
            "status": 503,
        },
        "geography_year": {
            "body": {
                "limit": 2,
                "offset": 0,
                "rows": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 2,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 200.0,
                        "median_area_weekly_pay_gbp": 150.0,
                        "min_area_weekly_pay_gbp": 100.0,
                        "pay_year": 2022,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 110.0,
                        "median_area_weekly_pay_gbp": 110.0,
                        "min_area_weekly_pay_gbp": 110.0,
                        "pay_year": 2023,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "total": 5,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:05:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000005",
                                    "evidence_sha256": (
                                        "0d7314082a0c6ec3950875746c4e892815766c7027c7bb78"
                                        "7273bb453c323e77"
                                    ),
                                },
                                {
                                    "accepted_at": "2026-12-06T12:01:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                                    "evidence_sha256": (
                                        "4cd6688c3a377e8fc95232fa98d3f0ac495a5de689bb786b"
                                        "69b0cee65a8c1616"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                            ),
                            "source_plan_sha256": (
                                "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:02:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000002",
                                    "evidence_sha256": (
                                        "ed385ee4dac2a56a91b0c7e011e0d5a8c148ef9f85249ffa"
                                        "7dc7ed7cd7f7c638"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                            ),
                            "source_plan_sha256": (
                                "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
            },
            "connections": 2,
            "status": 200,
        },
        "geography_year_candidate": {
            "body": {
                "limit": 50,
                "offset": 0,
                "rows": [
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 140.0,
                        "median_area_weekly_pay_gbp": 140.0,
                        "min_area_weekly_pay_gbp": 140.0,
                        "pay_year": 2024,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                ],
                "total": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:03:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000003",
                                    "evidence_sha256": (
                                        "4018cd6f724ac54e8029afe89be3908e6ec80a2264b35682"
                                        "7692b16bf3bd3bfe"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "de294bca3d6490afa9e365bcee88e4896ec3c24560269f1c7cda03562f092070"
                            ),
                            "source_plan_sha256": (
                                "f7a3bb8b2925fa2be5258e09c02c929b26ddd6133cf99371d7d1b9a755dcb096"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:04:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000004",
                                    "evidence_sha256": (
                                        "7b719ab7bc1d69ad178ba83a379687b57a6338ebaa849a13"
                                        "b70230cef0cc898e"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "1a54c7acaa01537b34c99751f566592ccb04f1d90cb5e4c94abbeac53c86b934"
                            ),
                            "source_plan_sha256": (
                                "3a2f8c499bc5feb6d70be75dc020e81fbd9182c61162981e46f65d75466d5a53"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
            },
            "connections": 2,
            "status": 200,
        },
        "health": {
            "body": {
                "status": "ok",
            },
            "connections": 0,
            "status": 200,
        },
        "invalid": {
            "body": {
                "detail": [
                    [
                        "query",
                        "limit",
                        "less_than_equal",
                    ],
                ],
            },
            "connections": 0,
            "status": 422,
        },
        "not_found": {
            "body": {
                "detail": "Requested vintage not found",
            },
            "connections": 1,
            "status": 404,
        },
        "openapi_as_parquet": True,
        "reader_identity": {
            "body": {
                "detail": "Curated data integrity failure",
            },
            "connections": 1,
            "status": 503,
        },
        "release_absent": {
            "body": {
                "detail": "No manually activated release",
            },
            "connections": 0,
            "status": 404,
        },
        "release_active": {
            "body": {
                "event_sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
                "generation": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:05:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000005",
                                    "evidence_sha256": (
                                        "0d7314082a0c6ec3950875746c4e892815766c7027c7bb78"
                                        "7273bb453c323e77"
                                    ),
                                },
                                {
                                    "accepted_at": "2026-12-06T12:01:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                                    "evidence_sha256": (
                                        "4cd6688c3a377e8fc95232fa98d3f0ac495a5de689bb786b"
                                        "69b0cee65a8c1616"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                            ),
                            "source_plan_sha256": (
                                "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:02:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000002",
                                    "evidence_sha256": (
                                        "ed385ee4dac2a56a91b0c7e011e0d5a8c148ef9f85249ffa"
                                        "7dc7ed7cd7f7c638"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                            ),
                            "source_plan_sha256": (
                                "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
            },
            "connections": 1,
            "status": 200,
        },
        "release_driver_failure": {
            "body": {
                "detail": "Curated data integrity failure",
            },
            "connections": 1,
            "status": 503,
        },
        "vintages": {
            "body": {
                "vintages": [
                    {
                        "citation": "ONS, Synthetic gross median weekly pay",
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "license_name": "Open Government Licence v3.0",
                        "license_url": (
                            "https://www.nationalarchives.gov.uk/doc/open-government-lice"
                            "nce/version/3/"
                        ),
                        "manifest_sha256": (
                            "1111111111111111111111111111111111111111111111111111111111111111"
                        ),
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "rows_with_pay": 6,
                        "rows_without_pay": 1,
                        "source_publisher": "Office for National Statistics",
                        "source_retrieved_at": "2026-10-31",
                        "source_rows": 7,
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "source_snapshot": "synthetic-test",
                        "source_url": "https://example.org/ons",
                        "tables": [
                            {
                                "evidence": [
                                    {
                                        "accepted_at": "2026-12-06T12:05:00+00:00",
                                        "attempt_id": "00000000-0000-0000-0000-000000000005",
                                        "evidence_sha256": (
                                            "0d7314082a0c6ec3950875746c4e892815766c7027c7"
                                            "bb787273bb453c323e77"
                                        ),
                                    },
                                    {
                                        "accepted_at": "2026-12-06T12:01:00+00:00",
                                        "attempt_id": "00000000-0000-0000-0000-000000000001",
                                        "evidence_sha256": (
                                            "4cd6688c3a377e8fc95232fa98d3f0ac495a5de689bb"
                                            "786b69b0cee65a8c1616"
                                        ),
                                    },
                                ],
                                "first_year": 2022,
                                "grain": [
                                    "geography",
                                    "pay_year",
                                ],
                                "last_year": 2025,
                                "records_accepted": 5,
                                "sink_snapshot_sha256": (
                                    "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b997"
                                    "38ead97dde59"
                                ),
                                "source_plan_sha256": (
                                    "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3"
                                    "ae6ccacff919"
                                ),
                                "table": "geography_year",
                            },
                            {
                                "evidence": [
                                    {
                                        "accepted_at": "2026-12-06T12:02:00+00:00",
                                        "attempt_id": "00000000-0000-0000-0000-000000000002",
                                        "evidence_sha256": (
                                            "ed385ee4dac2a56a91b0c7e011e0d5a8c148ef9f8524"
                                            "9ffa7dc7ed7cd7f7c638"
                                        ),
                                    },
                                ],
                                "first_year": 2022,
                                "grain": [
                                    "area_code",
                                    "reference_date",
                                ],
                                "last_year": 2025,
                                "records_accepted": 6,
                                "sink_snapshot_sha256": (
                                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b"
                                    "09ca04fa51e7"
                                ),
                                "source_plan_sha256": (
                                    "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd"
                                    "0edb1284746d"
                                ),
                                "table": "local_authority_yoy",
                            },
                        ],
                        "target_id": "example-target",
                    },
                    {
                        "citation": "ONS, Synthetic gross median weekly pay",
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "license_name": "Open Government Licence v3.0",
                        "license_url": (
                            "https://www.nationalarchives.gov.uk/doc/open-government-lice"
                            "nce/version/3/"
                        ),
                        "manifest_sha256": (
                            "1111111111111111111111111111111111111111111111111111111111111111"
                        ),
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "rows_with_pay": 6,
                        "rows_without_pay": 1,
                        "source_publisher": "Office for National Statistics",
                        "source_retrieved_at": "2026-10-31",
                        "source_rows": 7,
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                        "source_snapshot": "synthetic-test",
                        "source_url": "https://example.org/ons",
                        "tables": [
                            {
                                "evidence": [
                                    {
                                        "accepted_at": "2026-12-06T12:03:00+00:00",
                                        "attempt_id": "00000000-0000-0000-0000-000000000003",
                                        "evidence_sha256": (
                                            "4018cd6f724ac54e8029afe89be3908e6ec80a2264b3"
                                            "56827692b16bf3bd3bfe"
                                        ),
                                    },
                                ],
                                "first_year": 2022,
                                "grain": [
                                    "geography",
                                    "pay_year",
                                ],
                                "last_year": 2025,
                                "records_accepted": 5,
                                "sink_snapshot_sha256": (
                                    "de294bca3d6490afa9e365bcee88e4896ec3c24560269f1c7cda"
                                    "03562f092070"
                                ),
                                "source_plan_sha256": (
                                    "f7a3bb8b2925fa2be5258e09c02c929b26ddd6133cf99371d7d1"
                                    "b9a755dcb096"
                                ),
                                "table": "geography_year",
                            },
                            {
                                "evidence": [
                                    {
                                        "accepted_at": "2026-12-06T12:04:00+00:00",
                                        "attempt_id": "00000000-0000-0000-0000-000000000004",
                                        "evidence_sha256": (
                                            "7b719ab7bc1d69ad178ba83a379687b57a6338ebaa84"
                                            "9a13b70230cef0cc898e"
                                        ),
                                    },
                                ],
                                "first_year": 2022,
                                "grain": [
                                    "area_code",
                                    "reference_date",
                                ],
                                "last_year": 2025,
                                "records_accepted": 6,
                                "sink_snapshot_sha256": (
                                    "1a54c7acaa01537b34c99751f566592ccb04f1d90cb5e4c94abb"
                                    "eac53c86b934"
                                ),
                                "source_plan_sha256": (
                                    "3a2f8c499bc5feb6d70be75dc020e81fbd9182c61162981e46f6"
                                    "5d75466d5a53"
                                ),
                                "table": "local_authority_yoy",
                            },
                        ],
                        "target_id": "example-target",
                    },
                ],
            },
            "connections": 1,
            "status": 200,
        },
        "year_range": {
            "body": {
                "detail": "start_year must be <= end_year",
            },
            "connections": 0,
            "status": 422,
        },
    },
    "compare": {
        "limits_at_the_edge": {
            "policy_checks": [
                {
                    "maximum": 1,
                    "name": "added_rows",
                    "observed": 1,
                    "state": "pass",
                },
                {
                    "maximum": 1,
                    "name": "removed_rows",
                    "observed": 1,
                    "state": "pass",
                },
                {
                    "maximum": 4,
                    "name": "revised_rows",
                    "observed": 4,
                    "state": "pass",
                },
                {
                    "maximum": 1,
                    "name": "newly_missing_pay_rows",
                    "observed": 1,
                    "state": "pass",
                },
                {
                    "maximum": 0.0,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "pass",
                },
                {
                    "maximum": 5.0,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 5.0,
                    "state": "pass",
                },
            ],
            "status": "pass",
        },
        "loose": {
            "policy_checks": [
                {
                    "maximum": 5,
                    "name": "added_rows",
                    "observed": 1,
                    "state": "pass",
                },
                {
                    "maximum": 5,
                    "name": "removed_rows",
                    "observed": 1,
                    "state": "pass",
                },
                {
                    "maximum": 5,
                    "name": "revised_rows",
                    "observed": 4,
                    "state": "pass",
                },
                {
                    "maximum": 5,
                    "name": "newly_missing_pay_rows",
                    "observed": 1,
                    "state": "pass",
                },
                {
                    "maximum": 50.0,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "pass",
                },
                {
                    "maximum": 10.0,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 5.0,
                    "state": "pass",
                },
            ],
            "status": "pass",
        },
        "no_examples": {
            "added": [],
            "removed": [],
            "revised": [],
        },
        "one_limit": {
            "policy_checks": [
                {
                    "maximum": None,
                    "name": "added_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "removed_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": 3,
                    "name": "revised_rows",
                    "observed": 4,
                    "state": "breach",
                },
                {
                    "maximum": None,
                    "name": "newly_missing_pay_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 5.0,
                    "state": "skipped",
                },
            ],
            "status": "breach",
        },
        "refusals": {
            "baseline_model": "ComparisonError: baseline requires exact v1 registry/source pins",
            "boolean": "ComparisonError: max_removed_rows must be an integer",
            "candidate_commit": (
                "ComparisonError: candidate requires exact v1 registry/source pins"
            ),
            "candidate_sha": "ComparisonError: candidate requires exact v1 registry/source pins",
            "examples": (
                "ComparisonError: examples_per_change must be an integer between 0 and 100"
            ),
            "examples_negative": (
                "ComparisonError: examples_per_change must be an integer between 0 and 100"
            ),
            "fraction": "ComparisonError: max_revised_rows must be an integer",
            "infinite": (
                "ComparisonError: max_absolute_pay_revision_gbp must be a "
                "non-negative finite number"
            ),
            "nan": (
                "ComparisonError: max_absolute_pay_revision_gbp must be a "
                "non-negative finite number"
            ),
            "negative": "ComparisonError: max_added_rows must be a non-negative finite number",
            "percent": "ComparisonError: max_missing_pay_increase_pp cannot exceed 100.0",
            "tampered": (
                "ComparisonError: published Silver/Gold integrity or table "
                "contract failed <- CatalogError: curated Parquet no longer "
                "matches its receipt SHA-256"
            ),
            "unknown": "ComparisonError: both baseline and candidate must be curated exact pins",
        },
        "report": {
            "baseline": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "changed_fields": {
                "area_name": 1,
                "geography": 0,
                "lci_95_gbp": 0,
                "notes": 0,
                "pay_year": 0,
                "status_code": 2,
                "uci_95_gbp": 0,
                "weekly_pay_gbp": 3,
            },
            "counts": {
                "added": 1,
                "baseline_missing_pay_percent": 14.285714285714286,
                "baseline_rows": 7,
                "candidate_missing_pay_percent": 14.285714285714286,
                "candidate_rows": 7,
                "max_absolute_pay_revision_gbp": 5.0,
                "missing_pay_increase_pp": 0.0,
                "newly_missing_pay": 1,
                "newly_reported_pay": 1,
                "numeric_pay_revisions": 1,
                "removed": 1,
                "revised": 4,
                "unchanged": 2,
            },
            "examples": {
                "added": [
                    {
                        "area_code": "C001",
                        "baseline": None,
                        "candidate": {
                            "area_name": "Area C",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2025,
                            "status_code": None,
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": 330.0,
                        },
                        "change_type": "added",
                        "changed_fields": [],
                        "reference_date": "2025-04-01",
                    },
                ],
                "removed": [
                    {
                        "area_code": "B001",
                        "baseline": {
                            "area_name": "Area B",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2024,
                            "status_code": None,
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": 220.5,
                        },
                        "candidate": None,
                        "change_type": "removed",
                        "changed_fields": [],
                        "reference_date": "2024-04-01",
                    },
                ],
                "revised": [
                    {
                        "area_code": "A001",
                        "baseline": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": 90.0,
                            "notes": None,
                            "pay_year": 2022,
                            "status_code": None,
                            "uci_95_gbp": 110.0,
                            "weekly_pay_gbp": 100.0,
                        },
                        "candidate": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": 90.0,
                            "notes": None,
                            "pay_year": 2022,
                            "status_code": None,
                            "uci_95_gbp": 110.0,
                            "weekly_pay_gbp": 105.0,
                        },
                        "change_type": "revised",
                        "changed_fields": [
                            "weekly_pay_gbp",
                        ],
                        "reference_date": "2022-04-01",
                    },
                    {
                        "area_code": "A001",
                        "baseline": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2024,
                            "status_code": "x",
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": None,
                        },
                        "candidate": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2024,
                            "status_code": None,
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": 140.0,
                        },
                        "change_type": "revised",
                        "changed_fields": [
                            "weekly_pay_gbp",
                            "status_code",
                        ],
                        "reference_date": "2024-04-01",
                    },
                    {
                        "area_code": "A001",
                        "baseline": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": 120.0,
                            "notes": None,
                            "pay_year": 2025,
                            "status_code": None,
                            "uci_95_gbp": 140.0,
                            "weekly_pay_gbp": 130.0,
                        },
                        "candidate": {
                            "area_name": "Area Alpha",
                            "geography": "Local Authority District",
                            "lci_95_gbp": 120.0,
                            "notes": None,
                            "pay_year": 2025,
                            "status_code": None,
                            "uci_95_gbp": 140.0,
                            "weekly_pay_gbp": 130.0,
                        },
                        "change_type": "revised",
                        "changed_fields": [
                            "area_name",
                        ],
                        "reference_date": "2025-04-01",
                    },
                    {
                        "area_code": "B001",
                        "baseline": {
                            "area_name": "Area B",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2022,
                            "status_code": None,
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": 200.0,
                        },
                        "candidate": {
                            "area_name": "Area B",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2022,
                            "status_code": "x",
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": None,
                        },
                        "change_type": "revised",
                        "changed_fields": [
                            "weekly_pay_gbp",
                            "status_code",
                        ],
                        "reference_date": "2022-04-01",
                    },
                ],
            },
            "policy_checks": [
                {
                    "maximum": None,
                    "name": "added_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "removed_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "revised_rows",
                    "observed": 4,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "newly_missing_pay_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 5.0,
                    "state": "skipped",
                },
            ],
            "status": "pass",
        },
        "report_to_dict": True,
        "reversed": {
            "baseline": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "changed_fields": {
                "area_name": 1,
                "geography": 0,
                "lci_95_gbp": 0,
                "notes": 0,
                "pay_year": 0,
                "status_code": 2,
                "uci_95_gbp": 0,
                "weekly_pay_gbp": 3,
            },
            "counts": {
                "added": 1,
                "baseline_missing_pay_percent": 14.285714285714286,
                "baseline_rows": 7,
                "candidate_missing_pay_percent": 14.285714285714286,
                "candidate_rows": 7,
                "max_absolute_pay_revision_gbp": 5.0,
                "missing_pay_increase_pp": 0.0,
                "newly_missing_pay": 1,
                "newly_reported_pay": 1,
                "numeric_pay_revisions": 1,
                "removed": 1,
                "revised": 4,
                "unchanged": 2,
            },
            "examples": {
                "added": [
                    {
                        "area_code": "B001",
                        "baseline": None,
                        "candidate": {
                            "area_name": "Area B",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2024,
                            "status_code": None,
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": 220.5,
                        },
                        "change_type": "added",
                        "changed_fields": [],
                        "reference_date": "2024-04-01",
                    },
                ],
                "removed": [
                    {
                        "area_code": "C001",
                        "baseline": {
                            "area_name": "Area C",
                            "geography": "Local Authority District",
                            "lci_95_gbp": None,
                            "notes": None,
                            "pay_year": 2025,
                            "status_code": None,
                            "uci_95_gbp": None,
                            "weekly_pay_gbp": 330.0,
                        },
                        "candidate": None,
                        "change_type": "removed",
                        "changed_fields": [],
                        "reference_date": "2025-04-01",
                    },
                ],
                "revised": [
                    {
                        "area_code": "A001",
                        "baseline": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": 90.0,
                            "notes": None,
                            "pay_year": 2022,
                            "status_code": None,
                            "uci_95_gbp": 110.0,
                            "weekly_pay_gbp": 105.0,
                        },
                        "candidate": {
                            "area_name": "Area A",
                            "geography": "Local Authority District",
                            "lci_95_gbp": 90.0,
                            "notes": None,
                            "pay_year": 2022,
                            "status_code": None,
                            "uci_95_gbp": 110.0,
                            "weekly_pay_gbp": 100.0,
                        },
                        "change_type": "revised",
                        "changed_fields": [
                            "weekly_pay_gbp",
                        ],
                        "reference_date": "2022-04-01",
                    },
                ],
            },
            "policy_checks": [
                {
                    "maximum": None,
                    "name": "added_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "removed_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "revised_rows",
                    "observed": 4,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "newly_missing_pay_rows",
                    "observed": 1,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "skipped",
                },
                {
                    "maximum": None,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 5.0,
                    "state": "skipped",
                },
            ],
            "status": "pass",
        },
        "same_vintage": {
            "baseline": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "changed_fields": {
                "area_name": 0,
                "geography": 0,
                "lci_95_gbp": 0,
                "notes": 0,
                "pay_year": 0,
                "status_code": 0,
                "uci_95_gbp": 0,
                "weekly_pay_gbp": 0,
            },
            "counts": {
                "added": 0,
                "baseline_missing_pay_percent": 14.285714285714286,
                "baseline_rows": 7,
                "candidate_missing_pay_percent": 14.285714285714286,
                "candidate_rows": 7,
                "max_absolute_pay_revision_gbp": 0.0,
                "missing_pay_increase_pp": 0.0,
                "newly_missing_pay": 0,
                "newly_reported_pay": 0,
                "numeric_pay_revisions": 0,
                "removed": 0,
                "revised": 0,
                "unchanged": 7,
            },
            "examples": {
                "added": [],
                "removed": [],
                "revised": [],
            },
            "policy_checks": [
                {
                    "maximum": 0,
                    "name": "added_rows",
                    "observed": 0,
                    "state": "pass",
                },
                {
                    "maximum": 0,
                    "name": "removed_rows",
                    "observed": 0,
                    "state": "pass",
                },
                {
                    "maximum": 0,
                    "name": "revised_rows",
                    "observed": 0,
                    "state": "pass",
                },
                {
                    "maximum": 0,
                    "name": "newly_missing_pay_rows",
                    "observed": 0,
                    "state": "pass",
                },
                {
                    "maximum": 0.0,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "pass",
                },
                {
                    "maximum": 0.0,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 0.0,
                    "state": "pass",
                },
            ],
            "status": "pass",
        },
        "strict": {
            "policy_checks": [
                {
                    "maximum": 0,
                    "name": "added_rows",
                    "observed": 1,
                    "state": "breach",
                },
                {
                    "maximum": 0,
                    "name": "removed_rows",
                    "observed": 1,
                    "state": "breach",
                },
                {
                    "maximum": 0,
                    "name": "revised_rows",
                    "observed": 4,
                    "state": "breach",
                },
                {
                    "maximum": 0,
                    "name": "newly_missing_pay_rows",
                    "observed": 1,
                    "state": "breach",
                },
                {
                    "maximum": 0.0,
                    "name": "missing_pay_increase_pp",
                    "observed": 0.0,
                    "state": "pass",
                },
                {
                    "maximum": 0.0,
                    "name": "absolute_pay_revision_gbp",
                    "observed": 5.0,
                    "state": "breach",
                },
            ],
            "status": "breach",
        },
    },
    "compare_cli": {
        "loose": {
            "status": 0,
            "stderr": "",
            "stdout": "sha256:91270fbf65324f6b7fd155881a7c876b38db44491818665748a552925dd2d900",
        },
        "model_version": {
            "status": 0,
            "stderr": "",
            "stdout": "sha256:21a24fe4a2ca6af7e0ecc8062ae9685108328dd75e411a4937f8aa6869fe485f",
        },
        "pass": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "baseline": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "candidate": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",\n'
                '    "source_sha256": '
                '"777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"\n'
                "  },\n"
                '  "status": "pass",\n'
                '  "counts": {\n'
                '    "baseline_rows": 7,\n'
                '    "candidate_rows": 7,\n'
                '    "added": 1,\n'
                '    "removed": 1,\n'
                '    "revised": 4,\n'
                '    "unchanged": 2,\n'
                '    "newly_missing_pay": 1,\n'
                '    "newly_reported_pay": 1,\n'
                '    "numeric_pay_revisions": 1,\n'
                '    "max_absolute_pay_revision_gbp": 5.0,\n'
                '    "baseline_missing_pay_percent": 14.285714285714286,\n'
                '    "candidate_missing_pay_percent": 14.285714285714286,\n'
                '    "missing_pay_increase_pp": 0.0\n'
                "  },\n"
                '  "changed_fields": {\n'
                '    "area_name": 1,\n'
                '    "geography": 0,\n'
                '    "pay_year": 0,\n'
                '    "weekly_pay_gbp": 3,\n'
                '    "lci_95_gbp": 0,\n'
                '    "uci_95_gbp": 0,\n'
                '    "status_code": 2,\n'
                '    "notes": 0\n'
                "  },\n"
                '  "policy_checks": [\n'
                "    {\n"
                '      "name": "added_rows",\n'
                '      "state": "skipped",\n'
                '      "observed": 1,\n'
                '      "maximum": null\n'
                "    },\n"
                "    {\n"
                '      "name": "removed_rows",\n'
                '      "state": "skipped",\n'
                '      "observed": 1,\n'
                '      "maximum": null\n'
                "    },\n"
                "    {\n"
                '      "name": "revised_rows",\n'
                '      "state": "skipped",\n'
                '      "observed": 4,\n'
                '      "maximum": null\n'
                "    },\n"
                "    {\n"
                '      "name": "newly_missing_pay_rows",\n'
                '      "state": "skipped",\n'
                '      "observed": 1,\n'
                '      "maximum": null\n'
                "    },\n"
                "    {\n"
                '      "name": "missing_pay_increase_pp",\n'
                '      "state": "skipped",\n'
                '      "observed": 0.0,\n'
                '      "maximum": null\n'
                "    },\n"
                "    {\n"
                '      "name": "absolute_pay_revision_gbp",\n'
                '      "state": "skipped",\n'
                '      "observed": 5.0,\n'
                '      "maximum": null\n'
                "    }\n"
                "  ],\n"
                '  "examples": {\n'
                '    "added": [\n'
                "      {\n"
                '        "area_code": "C001",\n'
                '        "reference_date": "2025-04-01",\n'
                '        "change_type": "added",\n'
                '        "changed_fields": [],\n'
                '        "baseline": null,\n'
                '        "candidate": {\n'
                '          "area_name": "Area C",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2025,\n'
                '          "weekly_pay_gbp": 330.0,\n'
                '          "lci_95_gbp": null,\n'
                '          "uci_95_gbp": null,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        }\n"
                "      }\n"
                "    ],\n"
                '    "removed": [\n'
                "      {\n"
                '        "area_code": "B001",\n'
                '        "reference_date": "2024-04-01",\n'
                '        "change_type": "removed",\n'
                '        "changed_fields": [],\n'
                '        "baseline": {\n'
                '          "area_name": "Area B",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2024,\n'
                '          "weekly_pay_gbp": 220.5,\n'
                '          "lci_95_gbp": null,\n'
                '          "uci_95_gbp": null,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        },\n"
                '        "candidate": null\n'
                "      }\n"
                "    ],\n"
                '    "revised": [\n'
                "      {\n"
                '        "area_code": "A001",\n'
                '        "reference_date": "2022-04-01",\n'
                '        "change_type": "revised",\n'
                '        "changed_fields": [\n'
                '          "weekly_pay_gbp"\n'
                "        ],\n"
                '        "baseline": {\n'
                '          "area_name": "Area A",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2022,\n'
                '          "weekly_pay_gbp": 100.0,\n'
                '          "lci_95_gbp": 90.0,\n'
                '          "uci_95_gbp": 110.0,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        },\n"
                '        "candidate": {\n'
                '          "area_name": "Area A",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2022,\n'
                '          "weekly_pay_gbp": 105.0,\n'
                '          "lci_95_gbp": 90.0,\n'
                '          "uci_95_gbp": 110.0,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        }\n"
                "      },\n"
                "      {\n"
                '        "area_code": "A001",\n'
                '        "reference_date": "2024-04-01",\n'
                '        "change_type": "revised",\n'
                '        "changed_fields": [\n'
                '          "weekly_pay_gbp",\n'
                '          "status_code"\n'
                "        ],\n"
                '        "baseline": {\n'
                '          "area_name": "Area A",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2024,\n'
                '          "weekly_pay_gbp": null,\n'
                '          "lci_95_gbp": null,\n'
                '          "uci_95_gbp": null,\n'
                '          "status_code": "x",\n'
                '          "notes": null\n'
                "        },\n"
                '        "candidate": {\n'
                '          "area_name": "Area A",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2024,\n'
                '          "weekly_pay_gbp": 140.0,\n'
                '          "lci_95_gbp": null,\n'
                '          "uci_95_gbp": null,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        }\n"
                "      },\n"
                "      {\n"
                '        "area_code": "A001",\n'
                '        "reference_date": "2025-04-01",\n'
                '        "change_type": "revised",\n'
                '        "changed_fields": [\n'
                '          "area_name"\n'
                "        ],\n"
                '        "baseline": {\n'
                '          "area_name": "Area A",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2025,\n'
                '          "weekly_pay_gbp": 130.0,\n'
                '          "lci_95_gbp": 120.0,\n'
                '          "uci_95_gbp": 140.0,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        },\n"
                '        "candidate": {\n'
                '          "area_name": "Area Alpha",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2025,\n'
                '          "weekly_pay_gbp": 130.0,\n'
                '          "lci_95_gbp": 120.0,\n'
                '          "uci_95_gbp": 140.0,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        }\n"
                "      },\n"
                "      {\n"
                '        "area_code": "B001",\n'
                '        "reference_date": "2022-04-01",\n'
                '        "change_type": "revised",\n'
                '        "changed_fields": [\n'
                '          "weekly_pay_gbp",\n'
                '          "status_code"\n'
                "        ],\n"
                '        "baseline": {\n'
                '          "area_name": "Area B",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2022,\n'
                '          "weekly_pay_gbp": 200.0,\n'
                '          "lci_95_gbp": null,\n'
                '          "uci_95_gbp": null,\n'
                '          "status_code": null,\n'
                '          "notes": null\n'
                "        },\n"
                '        "candidate": {\n'
                '          "area_name": "Area B",\n'
                '          "geography": "Local Authority District",\n'
                '          "pay_year": 2022,\n'
                '          "weekly_pay_gbp": null,\n'
                '          "lci_95_gbp": null,\n'
                '          "uci_95_gbp": null,\n'
                '          "status_code": "x",\n'
                '          "notes": null\n'
                "        }\n"
                "      }\n"
                "    ]\n"
                "  }\n"
                "}\n"
            ),
        },
        "refusals": {
            "absent_root": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: both baseline and "
                    "candidate must be curated exact pins"
                ),
                "stdout": "",
            },
            "bad_commit": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: candidate requires "
                    "exact v1 registry/source pins"
                ),
                "stdout": "",
            },
            "examples": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: examples_per_change "
                    "must be an integer between 0 and 100"
                ),
                "stdout": "",
            },
            "nan": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: "
                    "max_absolute_pay_revision_gbp must be a non-negative finite number"
                ),
                "stdout": "",
            },
            "negative": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: max_added_rows must "
                    "be a non-negative finite number"
                ),
                "stdout": "",
            },
            "no_pins": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: the following "
                    "arguments are required: --baseline-registry-commit, "
                    "--baseline-source-sha256, --candidate-registry-commit, "
                    "--candidate-source-sha256"
                ),
                "stdout": "",
            },
            "not_a_number": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: argument "
                    "--max-revised-rows: invalid int value: 'three'"
                ),
                "stdout": "",
            },
            "percent": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: "
                    "max_missing_pay_increase_pp cannot exceed 100.0"
                ),
                "stdout": "",
            },
            "unknown": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-compare: error: both baseline and "
                    "candidate must be curated exact pins"
                ),
                "stdout": "",
            },
        },
        "same_vintage": {
            "status": 0,
            "stderr": "",
            "stdout": "sha256:c5febb63311ed55de04b65b6342aab0e232ee7a92e913bc258db4a95add479a4",
        },
        "strict": {
            "status": 1,
            "stderr": "",
            "stdout": "sha256:aec84b5aeeef6894bd994df60a69f4e7ebe12bf0df0d753cf048a007843f5ca5",
        },
    },
    "postgres": {
        "area_trend": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "execute",
                    "sha256:9ea3fd319d3b68980f91459ffc297e348827bce90135d3213a0d8d82cc9609db",
                    [
                        "ons-gross-median-weekly-pay",
                        "example-target",
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1001,
                    ],
                ],
                [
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
                    "execute",
                    "sha256:80d1ad73ec6b0b0c0bf801fae44594fcb6986841a9e956fc19ae72d079f32d4a",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "A001",
                        2023,
                    ],
                ],
                [
                    "execute",
                    "sha256:6f0c824f20578abe876ac5d6c73232e71f98b113c58fb76386ba08961a336ee7",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "A001",
                        2023,
                        10,
                        0,
                    ],
                ],
                [
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "rows": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2023,
                        "previous_weekly_pay_gbp": 100.0,
                        "previous_year": 2022,
                        "reference_date": "date: 2023-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 110.0,
                        "yoy_nominal_pct": 10.000000000000009,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "reference_date": "date: 2024-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": "x",
                        "weekly_pay_gbp": None,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": 2024,
                        "reference_date": "date: 2025-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 3,
            },
        },
        "area_trend_range": {
            "calls": "eddb087cb884c34c0d5d27da62e930948ecd8c36cd604f2926f147c2507a2151",
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "rows": [
                    {
                        "area_code": "B001",
                        "area_name": "Area B",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 200.0,
                        "previous_year": 2022,
                        "reference_date": "date: 2024-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 220.5,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 2,
            },
        },
        "area_trend_unknown": {
            "calls": "a8a531677eade3b0a1b553be487583f65800314c9a5ec2c35697b3a9e815b1d0",
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "rows": [],
                "total": 0,
            },
        },
        "before_connecting": {
            "area_code": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid area code",
            },
            "commit": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Exact model, registry and source pins are required",
            },
            "geography": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid geography filter",
            },
            "limit_boolean": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid bounded pagination",
            },
            "limit_over": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid bounded pagination",
            },
            "limit_zero": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid bounded pagination",
            },
            "model": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Exact model, registry and source pins are required",
            },
            "offset_over": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid bounded pagination",
            },
            "year": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid year filter",
            },
            "year_range": {
                "calls": 0,
                "connect": [],
                "outcome": "CatalogError: Invalid year range",
            },
        },
        "column_privileges": {
            "calls": 9,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: Reader service privileges are invalid",
        },
        "construction": {
            "blank_dsn": "CatalogError: A dedicated PostgreSQL reader DSN is required",
            "empty_dsn": "CatalogError: A dedicated PostgreSQL reader DSN is required",
            "inert": {
                "calls": [],
                "connect": [],
                "outcome": "example-target",
            },
            "target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
        },
        "contradictions": {
            "attempt": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": "CatalogError: PostgreSQL accepted data is unavailable or invalid",
            },
            "evidence": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": (
                    "CatalogError: Publication index contradicts immutable accepted evidence"
                ),
            },
            "path": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": (
                    "CatalogError: Publication index contradicts immutable accepted evidence"
                ),
            },
            "plan": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": (
                    "CatalogError: Publication index contradicts immutable accepted evidence"
                ),
            },
            "published_at": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": (
                    "CatalogError: Publication index contradicts immutable accepted evidence"
                ),
            },
            "records": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": (
                    "CatalogError: Publication index contradicts immutable accepted evidence"
                ),
            },
            "snapshot": {
                "calls": 13,
                "connect": [
                    [
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "outcome": (
                    "CatalogError: Publication index contradicts immutable accepted evidence"
                ),
            },
        },
        "drift_other_table": {
            "calls": 16,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "rows": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2022,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": None,
                        "reference_date": "date: 2022-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 100.0,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2023,
                        "previous_weekly_pay_gbp": 100.0,
                        "previous_year": 2022,
                        "reference_date": "date: 2023-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 110.0,
                        "yoy_nominal_pct": 10.000000000000009,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "reference_date": "date: 2024-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": "x",
                        "weekly_pay_gbp": None,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": 2024,
                        "reference_date": "date: 2025-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 4,
            },
        },
        "drift_page": {
            "calls": 14,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: PostgreSQL vintage differs from its accepted baseline",
        },
        "drift_verify": {
            "calls": 14,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: PostgreSQL vintage differs from its accepted baseline",
        },
        "driver_failure": {
            "calls": 0,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: PostgreSQL accepted data is unavailable or invalid",
        },
        "geography_year": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "execute",
                    "sha256:9ea3fd319d3b68980f91459ffc297e348827bce90135d3213a0d8d82cc9609db",
                    [
                        "ons-gross-median-weekly-pay",
                        "example-target",
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1001,
                    ],
                ],
                [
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
                    "execute",
                    "sha256:85dae56682d4290504c83eb906273bcd400b2e936cc5551d19f99dc47f614f3a",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "Local Authority District",
                    ],
                ],
                [
                    "execute",
                    "sha256:8a7cfedef31c17436e3aac18fa49717ecb2677a739b1a5e96f5b366d4ea98680",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        "Local Authority District",
                        2,
                        1,
                    ],
                ],
                [
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "rows": [
                    {
                        "areas_total": 1,
                        "areas_with_pay": 1,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 110.0,
                        "median_area_weekly_pay_gbp": 110.0,
                        "min_area_weekly_pay_gbp": 110.0,
                        "pay_year": 2023,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 220.5,
                        "median_area_weekly_pay_gbp": 220.5,
                        "min_area_weekly_pay_gbp": 220.5,
                        "pay_year": 2024,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "total": 4,
            },
        },
        "geography_year_by_year": {
            "calls": "7490e291a698d97178c59e85759ccc568893f571392c251e5bbd83522f2e7c3f",
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "rows": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 220.5,
                        "median_area_weekly_pay_gbp": 220.5,
                        "min_area_weekly_pay_gbp": 220.5,
                        "pay_year": 2024,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "total": 1,
            },
        },
        "get_vintage": {
            "calls": "c6570a5164db2ca8427a574cd0be67b3e7f3574576c5e9b5766c2e27c3d52e34",
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "artifacts": {
                    "geography_year": {
                        "path": (
                            "<scratch>/curated/gold/ons-gross-median-weekly-pay/v1/bbbbbb"
                            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/777d3cb7e887fa9899bc35911"
                            "beef894a91ef957018d91b4b5c54d5356862d34/geography_year.parquet"
                        ),
                        "rows": 5,
                        "sha256": (
                            "8530afbbf68c7f1189e1a16043f2d201f516dad7249eaca221e0ac5241c6fcb3"
                        ),
                    },
                    "local_authority_yoy": {
                        "path": (
                            "<scratch>/curated/gold/ons-gross-median-weekly-pay/v1/bbbbbb"
                            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/777d3cb7e887fa9899bc35911"
                            "beef894a91ef957018d91b4b5c54d5356862d34/local_authority_yoy."
                            "parquet"
                        ),
                        "rows": 6,
                        "sha256": (
                            "927a5633d244809858420ab75deb0953e8022eff994731b58a6261ba2efe37a1"
                        ),
                    },
                    "observations": {
                        "path": (
                            "<scratch>/curated/silver/ons-gross-median-weekly-pay/v1/bbbb"
                            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/777d3cb7e887fa9899bc359"
                            "11beef894a91ef957018d91b4b5c54d5356862d34/observations.parquet"
                        ),
                        "rows": 7,
                        "sha256": (
                            "03ab90bbcd77cd5058626a9889fb62f0071df9ce5e535944eb44a8fc4bfb3058"
                        ),
                    },
                },
                "citation": "ONS, Synthetic gross median weekly pay",
                "dataset_id": "ons-gross-median-weekly-pay",
                "key": {
                    "model_version": 1,
                    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "source_sha256": (
                        "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                    ),
                },
                "license_name": "Open Government Licence v3.0",
                "license_url": (
                    "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                ),
                "manifest_sha256": (
                    "1111111111111111111111111111111111111111111111111111111111111111"
                ),
                "rows_with_pay": 6,
                "rows_without_pay": 1,
                "source_publisher": "Office for National Statistics",
                "source_retrieved_at": "2026-10-31",
                "source_rows": 7,
                "source_snapshot": "synthetic-test",
                "source_url": "https://example.org/ons",
                "tables": [
                    {
                        "evidence": [
                            {
                                "accepted_at": "2026-12-06T12:03:00+00:00",
                                "attempt_id": "00000000-0000-0000-0000-000000000003",
                                "evidence_sha256": (
                                    "4018cd6f724ac54e8029afe89be3908e6ec80a2264b356827692"
                                    "b16bf3bd3bfe"
                                ),
                            },
                        ],
                        "first_year": 2022,
                        "grain": [
                            "geography",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "records_accepted": 5,
                        "sink_snapshot_sha256": (
                            "de294bca3d6490afa9e365bcee88e4896ec3c24560269f1c7cda03562f092070"
                        ),
                        "source_plan_sha256": (
                            "f7a3bb8b2925fa2be5258e09c02c929b26ddd6133cf99371d7d1b9a755dcb096"
                        ),
                        "table": "geography_year",
                    },
                    {
                        "evidence": [
                            {
                                "accepted_at": "2026-12-06T12:04:00+00:00",
                                "attempt_id": "00000000-0000-0000-0000-000000000004",
                                "evidence_sha256": (
                                    "7b719ab7bc1d69ad178ba83a379687b57a6338ebaa849a13b702"
                                    "30cef0cc898e"
                                ),
                            },
                        ],
                        "first_year": 2022,
                        "grain": [
                            "area_code",
                            "reference_date",
                        ],
                        "last_year": 2025,
                        "records_accepted": 6,
                        "sink_snapshot_sha256": (
                            "1a54c7acaa01537b34c99751f566592ccb04f1d90cb5e4c94abbeac53c86b934"
                        ),
                        "source_plan_sha256": (
                            "3a2f8c499bc5feb6d70be75dc020e81fbd9182c61162981e46f65d75466d5a53"
                        ),
                        "table": "local_authority_yoy",
                    },
                ],
                "target_id": "example-target",
            },
        },
        "identity_missing": {
            "calls": 8,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: A dedicated least-privilege reader identity is required",
        },
        "identity_not_reader": {
            "calls": 8,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: A dedicated least-privilege reader identity is required",
        },
        "identity_superuser": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: A dedicated least-privilege reader identity is required",
        },
        "identity_writer": {
            "calls": 8,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: A dedicated least-privilege reader identity is required",
        },
        "index_bound": {
            "calls": 13,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: Publication discovery exceeds its 1000-reference bound",
        },
        "index_pin": {
            "calls": 13,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: Exact model, registry and source pins are required",
        },
        "list_vintages": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "execute",
                    "sha256:2fb16ecdbd11396313c5fac66c2177a89bbe04ad023f3911ddac7df8f4d24e38",
                    [
                        "ons-gross-median-weekly-pay",
                        "example-target",
                        1001,
                    ],
                ],
                [
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": [
                {
                    "artifacts": {
                        "geography_year": {
                            "path": (
                                "<scratch>/curated/gold/ons-gross-median-weekly-pay/v1/aa"
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/e35cd19acb267c9b9"
                                "d941a567da1742efdf4394b1dde0778bc9fc5523057a879/geograph"
                                "y_year.parquet"
                            ),
                            "rows": 5,
                            "sha256": (
                                "bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf"
                            ),
                        },
                        "local_authority_yoy": {
                            "path": (
                                "<scratch>/curated/gold/ons-gross-median-weekly-pay/v1/aa"
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/e35cd19acb267c9b9"
                                "d941a567da1742efdf4394b1dde0778bc9fc5523057a879/local_au"
                                "thority_yoy.parquet"
                            ),
                            "rows": 6,
                            "sha256": (
                                "4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78"
                            ),
                        },
                        "observations": {
                            "path": (
                                "<scratch>/curated/silver/ons-gross-median-weekly-pay/v1/"
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/e35cd19acb267c9"
                                "b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879/observ"
                                "ations.parquet"
                            ),
                            "rows": 7,
                            "sha256": (
                                "9092e835138440762d8f02e16e07daa484b57e3aef1cd7a7bbf6a2ef1ccc9f22"
                            ),
                        },
                    },
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "key": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:05:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000005",
                                    "evidence_sha256": (
                                        "0d7314082a0c6ec3950875746c4e892815766c7027c7bb78"
                                        "7273bb453c323e77"
                                    ),
                                },
                                {
                                    "accepted_at": "2026-12-06T12:01:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                                    "evidence_sha256": (
                                        "4cd6688c3a377e8fc95232fa98d3f0ac495a5de689bb786b"
                                        "69b0cee65a8c1616"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                            ),
                            "source_plan_sha256": (
                                "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:02:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000002",
                                    "evidence_sha256": (
                                        "ed385ee4dac2a56a91b0c7e011e0d5a8c148ef9f85249ffa"
                                        "7dc7ed7cd7f7c638"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                            ),
                            "source_plan_sha256": (
                                "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
                {
                    "artifacts": {
                        "geography_year": {
                            "path": (
                                "<scratch>/curated/gold/ons-gross-median-weekly-pay/v1/bb"
                                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/777d3cb7e887fa989"
                                "9bc35911beef894a91ef957018d91b4b5c54d5356862d34/geograph"
                                "y_year.parquet"
                            ),
                            "rows": 5,
                            "sha256": (
                                "8530afbbf68c7f1189e1a16043f2d201f516dad7249eaca221e0ac5241c6fcb3"
                            ),
                        },
                        "local_authority_yoy": {
                            "path": (
                                "<scratch>/curated/gold/ons-gross-median-weekly-pay/v1/bb"
                                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/777d3cb7e887fa989"
                                "9bc35911beef894a91ef957018d91b4b5c54d5356862d34/local_au"
                                "thority_yoy.parquet"
                            ),
                            "rows": 6,
                            "sha256": (
                                "927a5633d244809858420ab75deb0953e8022eff994731b58a6261ba2efe37a1"
                            ),
                        },
                        "observations": {
                            "path": (
                                "<scratch>/curated/silver/ons-gross-median-weekly-pay/v1/"
                                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/777d3cb7e887fa9"
                                "899bc35911beef894a91ef957018d91b4b5c54d5356862d34/observ"
                                "ations.parquet"
                            ),
                            "rows": 7,
                            "sha256": (
                                "03ab90bbcd77cd5058626a9889fb62f0071df9ce5e535944eb44a8fc4bfb3058"
                            ),
                        },
                    },
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "key": {
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                    "tables": [
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:03:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000003",
                                    "evidence_sha256": (
                                        "4018cd6f724ac54e8029afe89be3908e6ec80a2264b35682"
                                        "7692b16bf3bd3bfe"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "geography",
                                "pay_year",
                            ],
                            "last_year": 2025,
                            "records_accepted": 5,
                            "sink_snapshot_sha256": (
                                "de294bca3d6490afa9e365bcee88e4896ec3c24560269f1c7cda03562f092070"
                            ),
                            "source_plan_sha256": (
                                "f7a3bb8b2925fa2be5258e09c02c929b26ddd6133cf99371d7d1b9a755dcb096"
                            ),
                            "table": "geography_year",
                        },
                        {
                            "evidence": [
                                {
                                    "accepted_at": "2026-12-06T12:04:00+00:00",
                                    "attempt_id": "00000000-0000-0000-0000-000000000004",
                                    "evidence_sha256": (
                                        "7b719ab7bc1d69ad178ba83a379687b57a6338ebaa849a13"
                                        "b70230cef0cc898e"
                                    ),
                                },
                            ],
                            "first_year": 2022,
                            "grain": [
                                "area_code",
                                "reference_date",
                            ],
                            "last_year": 2025,
                            "records_accepted": 6,
                            "sink_snapshot_sha256": (
                                "1a54c7acaa01537b34c99751f566592ccb04f1d90cb5e4c94abbeac53c86b934"
                            ),
                            "source_plan_sha256": (
                                "3a2f8c499bc5feb6d70be75dc020e81fbd9182c61162981e46f65d75466d5a53"
                            ),
                            "table": "local_authority_yoy",
                        },
                    ],
                    "target_id": "example-target",
                },
            ],
        },
        "metadata_changed": {
            "calls": 13,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: Accepted metadata changed during the request",
        },
        "no_publications": {
            "calls": 13,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": [],
        },
        "one_table": {
            "calls": 13,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: Both Gold tables must have accepted publication references",
        },
        "privileges": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: Reader service privileges are invalid",
        },
        "query_failure": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "execute",
                    "sha256:9ea3fd319d3b68980f91459ffc297e348827bce90135d3213a0d8d82cc9609db",
                    [
                        "ons-gross-median-weekly-pay",
                        "example-target",
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1001,
                    ],
                ],
                [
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
                    "execute",
                    "sha256:bfa70251018ae444024b92fdc2b9de17b535574deefe4053b10e65f874c53270",
                    [
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                    ],
                ],
                [
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "CatalogError: PostgreSQL accepted data is unavailable or invalid",
        },
        "unknown_vintage": {
            "calls": 13,
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": "VintageNotFound: Requested vintage has no indexed acceptance",
        },
        "verify_candidate": {
            "calls": "7ba1ec546e436c2b0b995238dd48c207305b6aeba4de261086f4bd00f43d1e5c",
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
                "status": "verified",
                "tables": {
                    "geography_year": {
                        "rows": 5,
                        "sink_snapshot_sha256": (
                            "de294bca3d6490afa9e365bcee88e4896ec3c24560269f1c7cda03562f092070"
                        ),
                    },
                    "local_authority_yoy": {
                        "rows": 6,
                        "sink_snapshot_sha256": (
                            "1a54c7acaa01537b34c99751f566592ccb04f1d90cb5e4c94abbeac53c86b934"
                        ),
                    },
                },
                "target_id": "example-target",
            },
        },
        "verify_vintage": {
            "calls": [
                [
                    "enter",
                ],
                [
                    "execute",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL search_path = pg_catalog, public",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL statement_timeout = '30000ms'",
                    None,
                ],
                [
                    "execute",
                    "SET LOCAL lock_timeout = '5000ms'",
                    None,
                ],
                [
                    "execute",
                    "sha256:003dd7e54510eba5b7704ec41d803cef6721950db1bee2dd2e8d2f0d2921c42d",
                    None,
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                        "public.ons_pay_geography_year",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                        "public.ons_pay_local_authority_yoy",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                        "dpl_curated.publications",
                    ],
                ],
                [
                    "execute",
                    "sha256:cd57330c9c3f1e3618384bc3af0da03b43f385b7f81d40b92ff938b5c5404ae7",
                    [
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                        "dpl_curated.schema_migrations",
                    ],
                ],
                [
                    "execute",
                    "sha256:9ea3fd319d3b68980f91459ffc297e348827bce90135d3213a0d8d82cc9609db",
                    [
                        "ons-gross-median-weekly-pay",
                        "example-target",
                        1,
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                        1001,
                    ],
                ],
                [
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
                    "rollback",
                ],
                [
                    "exit",
                ],
            ],
            "connect": [
                [
                    "postgresql://example.invalid/example_db",
                    {
                        "autocommit": False,
                        "connect_timeout": 10,
                    },
                ],
            ],
            "outcome": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
                "status": "verified",
                "tables": {
                    "geography_year": {
                        "rows": 5,
                        "sink_snapshot_sha256": (
                            "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                        ),
                    },
                    "local_authority_yoy": {
                        "rows": 6,
                        "sink_snapshot_sha256": (
                            "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                        ),
                    },
                },
                "target_id": "example-target",
            },
        },
    },
    "release": {
        "after_bootstrap": {
            "again": "ReleaseError: bootstrap is only valid before the first activation",
            "already_active": "ReleaseError: requested candidate is already active",
            "no_limits": "ReleaseError: promotion requires all six explicit comparison limits",
            "rollback_to_active": (
                "ReleaseError: rollback must target an earlier positive generation"
            ),
            "some_limits": "ReleaseError: promotion requires all six explicit comparison limits",
            "stale": "ReleaseError: stale expected release generation",
        },
        "before_bootstrap": {
            "blank_reason": "ReleaseError: reason must contain 1 to 500 nonblank characters",
            "long_reason": "ReleaseError: reason must contain 1 to 500 nonblank characters",
            "negative": "ReleaseError: expected_generation must be a non-negative integer",
            "rollback": "ReleaseError: no matching active generation for rollback",
            "stale": "ReleaseError: stale expected release generation",
            "unknown": (
                "ReleaseError: active release does not have trusted curated data "
                "<- VintageNotFound: the requested pinned ONS pay vintage was "
                "not curated"
            ),
            "with_limits": (
                "ReleaseError: bootstrap has no baseline; omit comparison policy limits"
            ),
            "without_bootstrap": "ReleaseError: first activation requires explicit --bootstrap",
            "written": False,
        },
        "bootstrap": {
            "action": "bootstrap",
            "applied": True,
            "baseline": None,
            "candidate": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "comparison": None,
            "eligible": True,
            "expected_generation": 0,
        },
        "bootstrap_active": {
            "body": {
                "event_sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
                "generation": 1,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "bootstrap_files": {
            ".release.lock": {
                "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            },
            "active.json": {
                "json": {
                    "active": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    "event_sha256": (
                        "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d"
                    ),
                    "generation": 1,
                    "pipeline_name": "ons_pay_release",
                    "schema_version": 1,
                },
                "sha256": "abafaff19c67de26d6a6a36a348051d6f0fee261e63036445bb90d6176ef60a1",
            },
            "events/62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d.json": {
                "json": {
                    "action": "bootstrap",
                    "comparison": None,
                    "created_at_utc": "2026-12-07T12:00:05+00:00",
                    "from_vintage": None,
                    "generation": 1,
                    "pipeline_name": "ons_pay_release",
                    "previous_event_sha256": None,
                    "reason": "First release",
                    "schema_version": 1,
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
            },
        },
        "bootstrap_preview": {
            "action": "bootstrap",
            "applied": False,
            "baseline": None,
            "candidate": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "comparison": None,
            "eligible": True,
            "expected_generation": 0,
        },
        "bootstrap_status": {
            "active": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "event_sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
            "events": [
                {
                    "action": "bootstrap",
                    "comparison": None,
                    "created_at_utc": "2026-12-07T12:00:05+00:00",
                    "from_vintage": None,
                    "generation": 1,
                    "previous_event_sha256": None,
                    "reason": "First release",
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            ],
            "generation": 1,
        },
        "breach": {
            "action": "promote",
            "applied": False,
            "baseline": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "comparison": (
                "sha256:92d388938a4cbad9dda3f2a786740e099f827933769373a9dc370690c80dd0d5"
            ),
            "eligible": False,
            "expected_generation": 1,
        },
        "breach_files": {
            ".release.lock": {
                "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            },
            "active.json": {
                "sha256": "abafaff19c67de26d6a6a36a348051d6f0fee261e63036445bb90d6176ef60a1",
            },
            "events/62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d.json": {
                "sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
            },
        },
        "breach_preview": {
            "action": "promote",
            "applied": False,
            "baseline": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "comparison": (
                "sha256:92d388938a4cbad9dda3f2a786740e099f827933769373a9dc370690c80dd0d5"
            ),
            "eligible": False,
            "expected_generation": 1,
        },
        "empty_active": {
            "body": {
                "detail": "No manually activated release",
            },
            "status": 404,
        },
        "empty_history": None,
        "empty_status": None,
        "locked_history": True,
        "pointer_failure": "ReleaseError: cannot atomically publish active release",
        "pointer_failure_files": [
            ".release.lock",
            "active.json",
            "events/1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae.json",
            "events/3a8e368005bb0cb2556d9c86f53c3e284bbc14540494953a0827ea6ba934626c.json",
            "events/5d26d87a840fa89ae413995ef847c7bbf2f20d594e7a24ade93ad463dcf16ffe.json",
            "events/62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d.json",
        ],
        "pointer_failure_status": 3,
        "promote": {
            "action": "promote",
            "applied": True,
            "baseline": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "comparison": (
                "sha256:3ac3d30329a20ca4178a8ebc71c9413918027dba641358c241ec56adf998276b"
            ),
            "eligible": True,
            "expected_generation": 1,
        },
        "promote_active": {
            "body": {
                "event_sha256": "1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae",
                "generation": 2,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "promote_files": {
            ".release.lock": {
                "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            },
            "active.json": {
                "json": {
                    "active": {
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                    "event_sha256": (
                        "1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae"
                    ),
                    "generation": 2,
                    "pipeline_name": "ons_pay_release",
                    "schema_version": 1,
                },
                "sha256": "c40afea791734e72dfda904b8d69d4b93dd9b095af835191c577e904a34dbe98",
            },
            "events/1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae.json": {
                "json": {
                    "action": "promote",
                    "comparison": {
                        "baseline": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                        "candidate": {
                            "model_version": 1,
                            "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "source_sha256": (
                                "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                            ),
                        },
                        "changed_fields": {
                            "area_name": 1,
                            "geography": 0,
                            "lci_95_gbp": 0,
                            "notes": 0,
                            "pay_year": 0,
                            "status_code": 2,
                            "uci_95_gbp": 0,
                            "weekly_pay_gbp": 3,
                        },
                        "counts": {
                            "added": 1,
                            "baseline_missing_pay_percent": 14.285714285714286,
                            "baseline_rows": 7,
                            "candidate_missing_pay_percent": 14.285714285714286,
                            "candidate_rows": 7,
                            "max_absolute_pay_revision_gbp": 5.0,
                            "missing_pay_increase_pp": 0.0,
                            "newly_missing_pay": 1,
                            "newly_reported_pay": 1,
                            "numeric_pay_revisions": 1,
                            "removed": 1,
                            "revised": 4,
                            "unchanged": 2,
                        },
                        "examples": {
                            "added": [
                                {
                                    "area_code": "C001",
                                    "baseline": None,
                                    "candidate": {
                                        "area_name": "Area C",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": None,
                                        "notes": None,
                                        "pay_year": 2025,
                                        "status_code": None,
                                        "uci_95_gbp": None,
                                        "weekly_pay_gbp": 330.0,
                                    },
                                    "change_type": "added",
                                    "changed_fields": [],
                                    "reference_date": "2025-04-01",
                                },
                            ],
                            "removed": [
                                {
                                    "area_code": "B001",
                                    "baseline": {
                                        "area_name": "Area B",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": None,
                                        "notes": None,
                                        "pay_year": 2024,
                                        "status_code": None,
                                        "uci_95_gbp": None,
                                        "weekly_pay_gbp": 220.5,
                                    },
                                    "candidate": None,
                                    "change_type": "removed",
                                    "changed_fields": [],
                                    "reference_date": "2024-04-01",
                                },
                            ],
                            "revised": [
                                {
                                    "area_code": "A001",
                                    "baseline": {
                                        "area_name": "Area A",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": 90.0,
                                        "notes": None,
                                        "pay_year": 2022,
                                        "status_code": None,
                                        "uci_95_gbp": 110.0,
                                        "weekly_pay_gbp": 100.0,
                                    },
                                    "candidate": {
                                        "area_name": "Area A",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": 90.0,
                                        "notes": None,
                                        "pay_year": 2022,
                                        "status_code": None,
                                        "uci_95_gbp": 110.0,
                                        "weekly_pay_gbp": 105.0,
                                    },
                                    "change_type": "revised",
                                    "changed_fields": [
                                        "weekly_pay_gbp",
                                    ],
                                    "reference_date": "2022-04-01",
                                },
                                {
                                    "area_code": "A001",
                                    "baseline": {
                                        "area_name": "Area A",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": None,
                                        "notes": None,
                                        "pay_year": 2024,
                                        "status_code": "x",
                                        "uci_95_gbp": None,
                                        "weekly_pay_gbp": None,
                                    },
                                    "candidate": {
                                        "area_name": "Area A",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": None,
                                        "notes": None,
                                        "pay_year": 2024,
                                        "status_code": None,
                                        "uci_95_gbp": None,
                                        "weekly_pay_gbp": 140.0,
                                    },
                                    "change_type": "revised",
                                    "changed_fields": [
                                        "weekly_pay_gbp",
                                        "status_code",
                                    ],
                                    "reference_date": "2024-04-01",
                                },
                                {
                                    "area_code": "A001",
                                    "baseline": {
                                        "area_name": "Area A",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": 120.0,
                                        "notes": None,
                                        "pay_year": 2025,
                                        "status_code": None,
                                        "uci_95_gbp": 140.0,
                                        "weekly_pay_gbp": 130.0,
                                    },
                                    "candidate": {
                                        "area_name": "Area Alpha",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": 120.0,
                                        "notes": None,
                                        "pay_year": 2025,
                                        "status_code": None,
                                        "uci_95_gbp": 140.0,
                                        "weekly_pay_gbp": 130.0,
                                    },
                                    "change_type": "revised",
                                    "changed_fields": [
                                        "area_name",
                                    ],
                                    "reference_date": "2025-04-01",
                                },
                                {
                                    "area_code": "B001",
                                    "baseline": {
                                        "area_name": "Area B",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": None,
                                        "notes": None,
                                        "pay_year": 2022,
                                        "status_code": None,
                                        "uci_95_gbp": None,
                                        "weekly_pay_gbp": 200.0,
                                    },
                                    "candidate": {
                                        "area_name": "Area B",
                                        "geography": "Local Authority District",
                                        "lci_95_gbp": None,
                                        "notes": None,
                                        "pay_year": 2022,
                                        "status_code": "x",
                                        "uci_95_gbp": None,
                                        "weekly_pay_gbp": None,
                                    },
                                    "change_type": "revised",
                                    "changed_fields": [
                                        "weekly_pay_gbp",
                                        "status_code",
                                    ],
                                    "reference_date": "2022-04-01",
                                },
                            ],
                        },
                        "policy_checks": [
                            {
                                "maximum": 5,
                                "name": "added_rows",
                                "observed": 1,
                                "state": "pass",
                            },
                            {
                                "maximum": 5,
                                "name": "removed_rows",
                                "observed": 1,
                                "state": "pass",
                            },
                            {
                                "maximum": 5,
                                "name": "revised_rows",
                                "observed": 4,
                                "state": "pass",
                            },
                            {
                                "maximum": 5,
                                "name": "newly_missing_pay_rows",
                                "observed": 1,
                                "state": "pass",
                            },
                            {
                                "maximum": 50.0,
                                "name": "missing_pay_increase_pp",
                                "observed": 0.0,
                                "state": "pass",
                            },
                            {
                                "maximum": 10.0,
                                "name": "absolute_pay_revision_gbp",
                                "observed": 5.0,
                                "state": "pass",
                            },
                        ],
                        "status": "pass",
                    },
                    "created_at_utc": "2026-12-07T12:00:06+00:00",
                    "from_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    "generation": 2,
                    "pipeline_name": "ons_pay_release",
                    "previous_event_sha256": (
                        "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d"
                    ),
                    "reason": "Approved",
                    "schema_version": 1,
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                },
                "sha256": "1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae",
            },
            "events/62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d.json": {
                "json": {
                    "action": "bootstrap",
                    "comparison": None,
                    "created_at_utc": "2026-12-07T12:00:05+00:00",
                    "from_vintage": None,
                    "generation": 1,
                    "pipeline_name": "ons_pay_release",
                    "previous_event_sha256": None,
                    "reason": "First release",
                    "schema_version": 1,
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
            },
        },
        "promote_preview": {
            "action": "promote",
            "applied": False,
            "baseline": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "comparison": (
                "sha256:3ac3d30329a20ca4178a8ebc71c9413918027dba641358c241ec56adf998276b"
            ),
            "eligible": True,
            "expected_generation": 1,
        },
        "promote_status": {
            "active": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "event_sha256": "1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae",
            "events": [
                {
                    "action": "bootstrap",
                    "comparison": None,
                    "created_at_utc": "2026-12-07T12:00:05+00:00",
                    "from_vintage": None,
                    "generation": 1,
                    "previous_event_sha256": None,
                    "reason": "First release",
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                {
                    "action": "promote",
                    "comparison": (
                        "sha256:3ac3d30329a20ca4178a8ebc71c9413918027dba641358c241ec56adf998276b"
                    ),
                    "created_at_utc": "2026-12-07T12:00:06+00:00",
                    "from_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    "generation": 2,
                    "previous_event_sha256": (
                        "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d"
                    ),
                    "reason": "Approved",
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                },
            ],
            "generation": 2,
        },
        "rollback": {
            "action": "rollback",
            "applied": True,
            "baseline": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "comparison": None,
            "eligible": True,
            "expected_generation": 2,
        },
        "rollback_active": {
            "body": {
                "event_sha256": "5d26d87a840fa89ae413995ef847c7bbf2f20d594e7a24ade93ad463dcf16ffe",
                "generation": 3,
                "vintage": {
                    "citation": "ONS, Synthetic gross median weekly pay",
                    "license_name": "Open Government Licence v3.0",
                    "license_url": (
                        "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
                    ),
                    "manifest_sha256": (
                        "1111111111111111111111111111111111111111111111111111111111111111"
                    ),
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Office for National Statistics",
                    "source_retrieved_at": "2026-10-31",
                    "source_rows": 7,
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                    "source_snapshot": "synthetic-test",
                    "source_url": "https://example.org/ons",
                },
            },
            "status": 200,
        },
        "rollback_again": "ReleaseError: rollback target is already active",
        "rollback_files": {
            ".release.lock": {
                "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            },
            "active.json": {
                "sha256": "e640dcb67fad78cfcafa86bfb48d75ea9c97070bd9ecfe41df695a7c48476c73",
            },
            "events/1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae.json": {
                "sha256": "1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae",
            },
            "events/5d26d87a840fa89ae413995ef847c7bbf2f20d594e7a24ade93ad463dcf16ffe.json": {
                "sha256": "5d26d87a840fa89ae413995ef847c7bbf2f20d594e7a24ade93ad463dcf16ffe",
            },
            "events/62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d.json": {
                "sha256": "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d",
            },
        },
        "rollback_pointer": {
            "active": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "event_sha256": "5d26d87a840fa89ae413995ef847c7bbf2f20d594e7a24ade93ad463dcf16ffe",
            "generation": 3,
            "pipeline_name": "ons_pay_release",
            "schema_version": 1,
        },
        "rollback_preview": {
            "action": "rollback",
            "applied": False,
            "baseline": {
                "model_version": 1,
                "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "source_sha256": (
                    "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                ),
            },
            "candidate": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "comparison": None,
            "eligible": True,
            "expected_generation": 2,
        },
        "rollback_refusals": {
            "blank_reason": "ReleaseError: reason must contain 1 to 500 nonblank characters",
            "same_generation": "ReleaseError: rollback must target an earlier positive generation",
            "stale": "ReleaseError: no matching active generation for rollback",
            "zero": "ReleaseError: rollback must target an earlier positive generation",
        },
        "rollback_status": {
            "active": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
            "event_sha256": "5d26d87a840fa89ae413995ef847c7bbf2f20d594e7a24ade93ad463dcf16ffe",
            "events": [
                {
                    "action": "bootstrap",
                    "comparison": None,
                    "created_at_utc": "2026-12-07T12:00:05+00:00",
                    "from_vintage": None,
                    "generation": 1,
                    "previous_event_sha256": None,
                    "reason": "First release",
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                {
                    "action": "promote",
                    "comparison": (
                        "sha256:3ac3d30329a20ca4178a8ebc71c9413918027dba641358c241ec56adf998276b"
                    ),
                    "created_at_utc": "2026-12-07T12:00:06+00:00",
                    "from_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                    "generation": 2,
                    "previous_event_sha256": (
                        "62de36c4720f9d55e158471910bef466bb2d0e8ce055035249a9d5fd6d52525d"
                    ),
                    "reason": "Approved",
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                },
                {
                    "action": "rollback",
                    "comparison": None,
                    "created_at_utc": "2026-12-07T12:00:07+00:00",
                    "from_vintage": {
                        "model_version": 1,
                        "registry_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "source_sha256": (
                            "777d3cb7e887fa9899bc35911beef894a91ef957018d91b4b5c54d5356862d34"
                        ),
                    },
                    "generation": 3,
                    "previous_event_sha256": (
                        "1a4398f72590c57bc60dd43561639dfef001344aed3b6a1929b75a2d677cdeae"
                    ),
                    "reason": "Revert",
                    "to_vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            ],
            "generation": 3,
        },
        "tampered": {
            "event_missing": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: cannot read valid release event",
            },
            "event_reason": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: content-addressed release event hash mismatch",
            },
            "events_file": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: unsafe release directory",
            },
            "pointer_event": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: cannot read valid release event",
            },
            "pointer_fields": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": (
                    "ReleaseError: invalid active release pointer fields in release history"
                ),
            },
            "pointer_generation": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: release event chain contradicts the active pointer",
            },
            "pointer_missing": {
                "active": {
                    "body": {
                        "detail": "No manually activated release",
                    },
                    "status": 404,
                },
                "history": None,
            },
            "pointer_schema": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: unknown active release schema",
            },
            "pointer_spacing": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": (
                    "ReleaseError: cannot read valid active release pointer <- "
                    "ReleaseError: noncanonical active release pointer JSON"
                ),
            },
            "pointer_vintage": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: invalid exact active vintage version/commit/hash",
            },
            "pointer_zero": {
                "active": {
                    "body": {
                        "detail": "Active release integrity failure",
                    },
                    "status": 503,
                },
                "history": "ReleaseError: release generation must be a positive integer",
            },
        },
    },
    "serve_cli": {
        "defaults": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
                [
                    "create_app",
                    "../data",
                    {},
                ],
                [
                    "run",
                    "example-app",
                    {
                        "host": "127.0.0.1",
                        "port": 8000,
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "missing_api": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
            ],
            "status": 2,
            "stderr": (
                "data-platform-lab ons-pay-serve: error: install the serving "
                "extra first: poetry install --extras serving"
            ),
            "stdout": "",
        },
        "missing_extra": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
            ],
            "status": 2,
            "stderr": (
                "data-platform-lab ons-pay-serve: error: install the serving "
                "extra first: poetry install --extras serving"
            ),
            "stdout": "",
        },
        "parquet": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
                [
                    "create_app",
                    "<scratch>/curated",
                    {},
                ],
                [
                    "run",
                    "example-app",
                    {
                        "host": "0.0.0.0",
                        "port": 9000,
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "postgresql": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
                [
                    "create_app",
                    "../data",
                    {
                        "backend": "postgresql",
                        "postgres_dsn": "postgresql://example.invalid/example_db",
                        "target_id": "example-target",
                    },
                ],
                [
                    "run",
                    "example-app",
                    {
                        "host": "127.0.0.1",
                        "port": 8000,
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "postgresql_ipv6": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
                [
                    "create_app",
                    "../data",
                    {
                        "backend": "postgresql",
                        "postgres_dsn": "postgresql://example.invalid/example_db",
                        "target_id": "example-target",
                    },
                ],
                [
                    "run",
                    "example-app",
                    {
                        "host": "::1",
                        "port": 65535,
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "postgresql_localhost": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
                [
                    "create_app",
                    "../data",
                    {
                        "backend": "postgresql",
                        "postgres_dsn": "postgresql://example.invalid/example_db",
                        "target_id": "example-target",
                    },
                ],
                [
                    "run",
                    "example-app",
                    {
                        "host": "localhost",
                        "port": 1,
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "reader_file": {
            "calls": [
                [
                    "import_module",
                    "api",
                ],
                [
                    "import_module",
                    "uvicorn",
                ],
                [
                    "create_app",
                    "../data",
                    {
                        "backend": "postgresql",
                        "postgres_dsn": "postgresql://example.invalid/example_db",
                        "target_id": "example-target",
                    },
                ],
                [
                    "run",
                    "example-app",
                    {
                        "host": "127.0.0.1",
                        "port": 8000,
                    },
                ],
            ],
            "status": 0,
            "stderr": "",
            "stdout": "",
        },
        "refusals": {
            "absent_reader_file": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: Cannot load reader "
                    "file: use a private regular UTF-8 file containing only "
                    "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                    "permissions on POSIX)."
                ),
                "stdout": "",
            },
            "bad_target": {
                "calls": [],
                "status": 2,
                "stderr": "data-platform-lab ons-pay-serve: error: Invalid publication target ID",
                "stdout": "",
            },
            "blank_dsn": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: Set "
                    "ONS_PAY_POSTGRES_READER_DSN or --reader-env-file for PostgreSQL"
                ),
                "stdout": "",
            },
            "both_sources": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: Unset "
                    "ONS_PAY_POSTGRES_READER_DSN when using --reader-env-file"
                ),
                "stdout": "",
            },
            "directory_reader_file": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: Cannot load reader "
                    "file: use a private regular UTF-8 file containing only "
                    "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                    "permissions on POSIX)."
                ),
                "stdout": "",
            },
            "empty_both_sources": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: Unset "
                    "ONS_PAY_POSTGRES_READER_DSN when using --reader-env-file"
                ),
                "stdout": "",
            },
            "ipv6_any": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: PostgreSQL serving "
                    "requires loopback until HTTP authentication is configured"
                ),
                "stdout": "",
            },
            "network_host": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: PostgreSQL serving "
                    "requires loopback until HTTP authentication is configured"
                ),
                "stdout": "",
            },
            "no_dsn": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: Set "
                    "ONS_PAY_POSTGRES_READER_DSN or --reader-env-file for PostgreSQL"
                ),
                "stdout": "",
            },
            "no_target": {
                "calls": [],
                "status": 2,
                "stderr": "data-platform-lab ons-pay-serve: error: Set --target-id for PostgreSQL",
                "stdout": "",
            },
            "port_over": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: --port must be between 1 and 65535"
                ),
                "stdout": "",
            },
            "port_text": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: argument --port: "
                    "invalid int value: 'http'"
                ),
                "stdout": "",
            },
            "port_zero": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: --port must be between 1 and 65535"
                ),
                "stdout": "",
            },
            "reader_file_for_parquet": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: --target-id and "
                    "--reader-env-file require --backend postgresql"
                ),
                "stdout": "",
            },
            "reader_files": {
                "blank": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "empty": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "exported": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "large": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "nested": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "not_utf8": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "nul": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "null": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "number": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "other_name": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "single_quoted": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "trailing": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "two": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
                "unquoted": {
                    "calls": [],
                    "status": 2,
                    "stderr": (
                        "data-platform-lab ons-pay-serve: error: Cannot load reader "
                        "file: use a private regular UTF-8 file containing only "
                        "ONS_PAY_POSTGRES_READER_DSN=<JSON string> (owner-only "
                        "permissions on POSIX)."
                    ),
                    "stdout": "",
                },
            },
            "remote_host": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: PostgreSQL serving "
                    "requires loopback until HTTP authentication is configured"
                ),
                "stdout": "",
            },
            "target_for_parquet": {
                "calls": [],
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-serve: error: --target-id and "
                    "--reader-env-file require --backend postgresql"
                ),
                "stdout": "",
            },
        },
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    modules = SimpleNamespace(
        curation=curation,
        catalog=catalog,
        publish_plan=publish_plan,
        publish_sinks=publish_sinks,
        publish_reconcile=publish_reconcile,
        publish_evidence=publish_evidence,
        postgres_catalog=postgres_catalog,
        api=api,
        serving_cli=serving_cli,
        compare=compare,
        compare_cli=compare_cli,
        release_store=release_store,
        LocalBlobStore=LocalBlobStore,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
