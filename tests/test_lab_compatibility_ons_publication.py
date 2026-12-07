"""Byte-equality with data-platform-lab for the P6-5a modules: ONS publication.

Publication plans are identified by the SHA-256 of their canonical records, and every record by
the SHA-256 of its table, vintage and business key; sinks are written with the DDL, upserts and
documents the adapters issue, and read back with the reconcilers' queries; and the gate's
acceptance, the evidence archive's content-addressed records, the publication-status report, its
Prometheus textfile and each command's JSON are read by the lab's tools, by monitors and by
people. None of them may change when the lab starts importing these modules from here. Every
expected value below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a
``git archive`` export, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1, on Python 3.13),
and frozen here. The scenario code is shared: it is the code that ran against the lab. Clocks and
attempt identifiers are fixed; PostgreSQL connections, MongoDB collections and the drivers that
open them are recording stand-ins, never databases; and every input is a neutral example. Paths
under the scratch directory are given a neutral name, since they differ per run and per platform.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import io
import json
import math
import os
import re
import sys
import uuid
from collections.abc import Callable, Iterator
from dataclasses import fields, is_dataclass, replace
from datetime import UTC, date, datetime, timedelta, timezone, tzinfo
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Self

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.ons_pay import (
    catalog,
    curation,
    publish_cli,
    publish_evidence,
    publish_evidence_cli,
    publish_gate,
    publish_plan,
    publish_plan_cli,
    publish_reconcile,
    publish_sinks,
)
from data_platform_pipelines.ons_pay.monitoring import publication_status, publication_status_cli

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# curation/ons_pay.py, serving/catalog.py, serving/publish_plan, _plan_cli, _sinks, _reconcile,
# _gate, _evidence, _evidence_cli and _cli, and observability/ons_pay_publication_status and
# _status_cli at SOURCE_COMMIT. ``scenarios`` takes ``modules``, the modules it drives in the
# roles the lab's play (``curation``, ``catalog``, ``publish_plan``, ``publish_plan_cli``,
# ``publish_sinks``, ``publish_reconcile``, ``publish_gate``, ``publish_evidence``,
# ``publish_evidence_cli``, ``publish_cli``, ``publication_status`` and
# ``publication_status_cli``, and the ``LocalBlobStore`` class), and an empty scratch directory.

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
START = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
"""The fixed clock's origin; its first reading is one second later."""
AT = START - timedelta(days=1)
"""When the archive's example attempts start: attempt ``n`` ends ``n`` minutes later."""
DSN = "postgresql://example.invalid/example_db"
POOLED_DSN = "postgresql://example-pooler.example.invalid/example_db"
MONGODB_URI = "mongodb://example.invalid:27017"
DATABASE = "example_db"
TARGET = "example-target"
DROP = object()
"""Marks a field that ``_changed`` removes."""


def _digest(data: str | bytes) -> str:
    return hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data).hexdigest()


class _Clock(datetime):
    """Stands in for ``datetime`` in the modules under test: each reading is one second on."""

    ticks = 0

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        _Clock.ticks += 1
        return cls.fromtimestamp(START.timestamp() + _Clock.ticks, UTC)


CHECKED = _Clock(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
"""When the status checks that take a reference time are made: a day after AT."""


class _Ticks:
    """Stands in for ``time``: a monotonic clock that reads, and moves on, the fixed clock."""

    @staticmethod
    def monotonic() -> float:
        _Clock.ticks += 1
        return float(_Clock.ticks)


class _Ids:
    """Stands in for ``uuid4``: identifiers 1, 2, 3 and so on."""

    calls = 0

    @staticmethod
    def uuid4() -> uuid.UUID:
        _Ids.calls += 1
        return uuid.UUID(int=_Ids.calls)


def _attempt_id(number: int) -> str:
    """The canonical UUID of the archive's example attempt ``number``."""
    return str(uuid.UUID(int=number))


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
    """Fixed clocks and identifiers in every module that reads them, from their start."""
    _Clock.ticks = _Ids.calls = 0
    with contextlib.ExitStack() as stack:
        for module in (modules.curation, modules.publish_cli, modules.publication_status):
            stack.enter_context(_patched(module, datetime=_Clock))
        for module in (modules.curation, modules.publish_cli):
            stack.enter_context(_patched(module, uuid4=_Ids.uuid4))
        stack.enter_context(_patched(modules.publish_cli, time=_Ticks))
        yield


class _PosixOs:
    """The ``os`` module, with the ``O_NOFOLLOW`` flag a host without it lacks."""

    O_NOFOLLOW = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(os, name)


@contextlib.contextmanager
def _posix(modules: Any) -> Iterator[None]:
    """Stand-ins, on a host without POSIX locks and directory handles, for those the evidence
    archive takes before it writes: a lock that always succeeds and a directory sync that does
    nothing. Neither changes what the archive writes or reads; on POSIX the archive runs as is."""
    if os.name == "posix":
        yield
        return
    lock = ModuleType("fcntl")
    vars(lock).update(LOCK_EX=2, LOCK_UN=8, flock=lambda descriptor, operation: None)
    saved = sys.modules.get("fcntl")
    sys.modules["fcntl"] = lock
    try:
        with _patched(modules.publish_evidence, os=_PosixOs(), _sync_directory=lambda path: None):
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


def _detail(detail: Any, *, full: bool) -> Any:
    """A call's ``detail`` as JSON holds it; unless ``full``, one whose JSON is longer than 100
    characters (a statement, a batch of rows or a document) as the SHA-256 of that JSON. The
    sink and reconciliation scenarios record their calls in full."""
    plain = _plain(detail)
    text = json.dumps(plain, sort_keys=True, ensure_ascii=False)
    return plain if full or len(text) <= 100 else f"sha256:{_digest(text)}"


def _changed(record: dict[str, Any], path: str, value: Any) -> dict[str, Any]:
    """A deep copy of ``record`` whose field at the dotted ``path`` is ``value``, or is
    removed if ``value`` is ``DROP``."""
    result = copy.deepcopy(record)
    *parents, name = path.split(".")
    target = result
    for parent in parents:
        target = target[parent]
    if value is DROP:
        del target[name]
    else:
        target[name] = value
    return result


def _curated(modules: Any, scratch: Path, commit: str = COMMIT_A) -> tuple[Path, Any]:
    """Curate the example CSV, as ingested from the registry at ``commit``, into
    ``scratch/curated``, as the lab's tests do; return that root and the vintage's key."""
    root = scratch / "curated"
    payload = PAY_CSV.encode("utf-8-sig")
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


def _plan(modules: Any, root: Path, vintage: Any, table: str, shape: str) -> Any:
    return modules.publish_plan.plan_ons_pay_publishing(
        data_root=root, vintage=vintage, table=table, shape=shape
    )


class _Result:
    """What a stand-in connection's ``execute`` returns: rows, and a ``close`` it records."""

    def __init__(self, connection: _Postgres, rows: list[tuple[object, ...]]) -> None:
        self.connection, self.rows = connection, rows

    def fetchall(self) -> list[tuple[object, ...]]:
        self.connection.step("fetchall", len(self.rows))
        return self.rows

    def close(self) -> None:
        self.connection.step("result.close")


class _Cursor:
    def __init__(self, connection: _Postgres) -> None:
        self.connection = connection

    def executemany(self, query: str, params_seq: Any) -> None:
        params = list(params_seq)
        self.connection.step("executemany", query, params)
        names = re.search(r"\(([^)]*)\)", query)
        assert names is not None
        for values in params:
            row = dict(zip(names[1].split(", "), values, strict=True))
            self.connection.pending[str(row["record_id"])] = row

    def close(self) -> None:
        self.connection.step("cursor.close")


class _Postgres:
    """A recording stand-in for a psycopg connection. It records every call in ``calls``,
    keeps the rows a committed upsert wrote, answers the reconciliation SELECT from them, and
    raises an ``OSError`` at each step ``fail`` names. ``tamper`` changes the stored rows before
    the first read; ``full`` records long call details in full."""

    def __init__(
        self,
        *,
        fail: str = "",
        tamper: Callable[[dict[str, Any]], None] | None = None,
        full: bool = False,
    ) -> None:
        self.autocommit = False
        self.read_only = False
        self.fail, self.tamper, self.full = fail, tamper, full
        self.calls: list[Any] = []
        self.rows: dict[str, dict[str, Any]] = {}
        self.pending: dict[str, dict[str, Any]] = {}

    def step(self, name: str, *details: Any) -> None:
        self.calls.append([name, *(_detail(detail, full=self.full) for detail in details)])
        if name in self.fail.split():
            raise OSError(f"example {name} failure")

    def execute(self, query: str, params: tuple[object, ...] | None = None) -> Any:
        if params is None:
            self.step("execute", query)
            return None
        if query.startswith("SELECT pg_catalog.set_config"):
            self.step("set_config", query, params)
            return _Result(self, [])
        self.step("select", query, params)
        if self.tamper is not None:
            self.tamper(self.rows)
            self.tamper = None
        selected = re.match(r"SELECT (.*?) FROM", query)
        assert selected is not None
        names = selected[1].split(", ")
        model_version, registry_commit, source_sha256, limit = params
        rows = [
            tuple(row[name] for name in names)
            for _, row in sorted(self.rows.items())
            if (row["model_version"], row["registry_commit"], row["source_sha256"])
            == (model_version, registry_commit, source_sha256)
        ]
        return _Result(self, rows[: int(str(limit))])

    def cursor(self) -> _Cursor:
        self.step("cursor")
        return _Cursor(self)

    def commit(self) -> None:
        self.step("commit")
        self.rows.update(self.pending)
        self.pending.clear()

    def rollback(self) -> None:
        self.pending.clear()
        self.step("rollback")

    def close(self) -> None:
        self.step("close")


def _field(document: Any, path: str) -> Any:
    for name in path.split("."):
        document = document.get(name) if isinstance(document, dict) else None
    return document


class _Found:
    """What a stand-in collection's ``find`` returns: the documents, and a ``limit`` it
    records."""

    def __init__(self, calls: list[Any], documents: list[dict[str, Any]]) -> None:
        self.calls, self.documents = calls, documents

    def limit(self, limit: int) -> _Found:
        self.calls.append(["limit", limit])
        return self

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.documents)


class _Mongo:
    """A recording stand-in for a pymongo client, database and collection at once. It records
    every call in ``calls``, keeps the documents replaced into it, answers ``find`` from them,
    and raises an ``OSError`` at each step ``fail`` names. ``acknowledged`` is what each
    replacement reports; ``tamper`` changes the stored documents before the first read;
    ``full`` records long call details in full."""

    def __init__(
        self,
        *,
        fail: str = "",
        acknowledged: bool = True,
        tamper: Callable[[dict[str, Any]], None] | None = None,
        full: bool = False,
    ) -> None:
        self.fail, self.acknowledged, self.tamper = fail, acknowledged, tamper
        self.full = full
        self.calls: list[Any] = []
        self.documents: dict[str, dict[str, Any]] = {}

    def step(self, name: str, *details: Any) -> None:
        self.calls.append([name, *(_detail(detail, full=self.full) for detail in details)])
        if name in self.fail.split():
            raise OSError(f"example {name} failure")

    def __getitem__(self, name: str) -> _Mongo:
        self.step("select", name)
        return self

    def replace_one(
        self, filter: dict[str, str], replacement: dict[str, object], *, upsert: bool
    ) -> Any:
        self.step("replace_one", filter, replacement, upsert)
        self.documents[filter["_id"]] = copy.deepcopy(replacement)
        return SimpleNamespace(acknowledged=self.acknowledged)

    def find(self, filter: dict[str, object]) -> _Found:
        self.step("find", filter)
        if self.tamper is not None:
            self.tamper(self.documents)
            self.tamper = None
        documents = [
            copy.deepcopy(document)
            for _, document in sorted(self.documents.items())
            if all(_field(document, name) == value for name, value in filter.items())
        ]
        return _Found(self.calls, documents)

    def close(self) -> None:
        self.step("close")


class _Rows:
    """A stand-in PostgreSQL reader that returns the rows it is given, as a driver might."""

    def __init__(self, rows: list[Any]) -> None:
        self.rows = rows

    def execute(self, query: str, params: tuple[object, ...]) -> Any:
        return SimpleNamespace(fetchall=lambda: self.rows)


class _Documents:
    """A stand-in MongoDB reader that returns the documents it is given, as a driver might."""

    def __init__(self, documents: list[Any]) -> None:
        self.documents = documents

    def find(self, filter: dict[str, object]) -> _Found:
        return _Found([], self.documents)


class _Driver:
    """Stands in for psycopg and pymongo: records how the command opens its client, which is
    ``client``, or fails to."""

    def __init__(self, client: Any, *, fail: bool) -> None:
        self.client, self.fail = client, fail

    def _open(self, name: str, address: str, options: dict[str, Any]) -> Any:
        self.client.calls.append([name, address, _plain(options)])
        if self.fail:
            raise OSError(f"example {name} failure")
        return self.client

    def connect(self, address: str, **options: Any) -> Any:
        return self._open("connect", address, options)

    def MongoClient(self, address: str, **options: Any) -> Any:
        return self._open("MongoClient", address, options)


@contextlib.contextmanager
def _drivers(
    modules: Any, client: Any, *, missing: bool = False, fail: bool = False
) -> Iterator[None]:
    """The publish command's driver imports, recorded in ``client.calls``: each returns a
    ``_Driver`` that opens ``client``, or raises ``ImportError`` if ``missing``."""

    def import_module(name: str) -> Any:
        client.calls.append(["import_module", name])
        if missing:
            raise ImportError(name)
        return _Driver(client, fail=fail)

    with _patched(modules.publish_cli, importlib=SimpleNamespace(import_module=import_module)):
        yield


def _drift_rows(rows: dict[str, Any]) -> None:
    """Change one stored value, lose one record and add one the plan lacks."""
    first, second = sorted(rows)[:2]
    rows[first] = {**rows[first], "pay_year": rows[first]["pay_year"] + 1}
    del rows[second]
    rows["f" * 64] = {**rows[first], "record_id": "f" * 64}


def _drift_documents(documents: dict[str, Any]) -> None:
    """Change one stored value, add a field, lose one document and add one the plan lacks."""
    first, second = sorted(documents)[:2]
    changed = copy.deepcopy(documents[first])
    changed["data"]["pay_year"] += 1
    changed["note"] = "example"
    documents[first] = changed
    del documents[second]
    documents["f" * 64] = {**copy.deepcopy(changed), "_id": "f" * 64}


def _sink(plan: Any) -> str:
    return "postgresql" if plan.shape == "relational" else "mongodb"


def _attempt(modules: Any, plan: Any, *, drift: bool = False) -> tuple[Any, Any]:
    """The write receipt and read-back report of publishing ``plan`` to a stand-in sink."""
    if plan.shape == "relational":
        connection = _Postgres(tamper=_drift_rows if drift else None)
        receipt = modules.publish_sinks.publish_postgres(plan, connection)
        return receipt, modules.publish_reconcile.reconcile_postgres(plan, connection)
    collection = _Mongo(tamper=_drift_documents if drift else None)
    receipt = modules.publish_sinks.publish_mongodb(plan, collection)
    return receipt, modules.publish_reconcile.reconcile_mongodb(plan, collection)


def _evidence(
    modules: Any,
    plan: Any,
    number: int,
    *,
    outcome: str = "accepted",
    target_id: str | None = None,
    ended: datetime | None = None,
) -> Any:
    """The evidence of example attempt ``number``, which ends ``number`` minutes after AT
    (or at ``ended``) after 30 seconds: ``accepted``, ``rejected`` (its read-back drifted) or
    ``failed`` (with a database error, before any write)."""
    receipt = report = None
    if outcome != "failed":
        receipt, report = _attempt(modules, plan, drift=outcome == "rejected")
    end = AT + timedelta(minutes=number) if ended is None else ended
    return modules.publish_evidence._build(
        plan,
        sink=_sink(plan),
        attempt_id=_attempt_id(number),
        started_at=end - timedelta(seconds=30),
        ended_at=end,
        receipt=receipt,
        report=report,
        failure_code="database_error" if outcome == "failed" else None,
        target_id=target_id,
    )


def _store(root: Path, *records: Any) -> Path:
    """Write ``records`` into the evidence archive under ``root`` as the archive names them."""
    directory = root / "manifests" / "ons_pay_publication"
    directory.mkdir(parents=True, exist_ok=True)
    for evidence in records:
        (directory / f"{evidence.record_sha256}.json").write_bytes(evidence.payload)
    return root


def _archive(root: Path) -> dict[str, Any]:
    """The names of the files in the evidence archive under ``root``, and whether each record's
    name is the SHA-256 of its bytes, which the names thereby pin."""
    directory = root / "manifests" / "ons_pay_publication"
    names = sorted(path.name for path in directory.iterdir())
    records = [directory / name for name in names if name.endswith(".json")]
    return {
        "names": names,
        "content_addressed": all(_digest(path.read_bytes()) == path.stem for path in records),
    }


def _metrics(text: str) -> dict[str, Any]:
    """Prometheus text as its lines, with the label set of its first sample, which every sample
    starts with, written once: ``{<labels>`` in each line for ``{`` and that set."""
    first = re.search(r"\{([^}]*)\}", text)
    labels = first[1] if first else ""
    return {"labels": labels, "lines": text.replace("{" + labels, "{<labels>").split("\n")}


def plan_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Publication plans, record identities, and every refusal of the planner and of plan
    validation."""
    root, vintage = _curated(modules, scratch)
    planner = modules.publish_plan
    results: dict[str, Any] = {"plans": {}}
    plans = {}
    for table in ("geography_year", "local_authority_yoy"):
        for shape in ("relational", "document"):
            plans[table, shape] = _plan(modules, root, vintage, table, shape)
            results["plans"][f"{table} {shape}"] = _plain(plans[table, shape].to_dict())
    results["identity"] = {
        "record_id": planner._id(
            table="local_authority_yoy",
            vintage=vintage,
            grain={"area_code": "A001", "reference_date": "2022-04-01"},
        ),
        "canonical_json": planner._canonical_json(
            {"b": [1, 2.5, None], "a": "£", "c": {"z": True}}
        ).decode("utf-8"),
    }

    def plan(**changes: Any) -> Any:
        arguments = {
            "data_root": root,
            "vintage": vintage,
            "table": "local_authority_yoy",
            "shape": "relational",
            **changes,
        }
        return partial(planner.plan_ons_pay_publishing, **arguments)

    key = modules.catalog.VintageKey
    results["max_rows_6"] = _outcome(lambda: plan(max_rows=6)().records_sha256)
    results["request_refusals"] = {
        "model_version_2": _outcome(plan(vintage=key(2, COMMIT_A, vintage.source_sha256))),
        "model_version_true": _outcome(plan(vintage=key(True, COMMIT_A, vintage.source_sha256))),
        "upper_case_commit": _outcome(plan(vintage=key(1, "A" * 40, vintage.source_sha256))),
        "short_sha256": _outcome(plan(vintage=key(1, COMMIT_A, "c" * 63))),
        "uncurated_vintage": _outcome(plan(vintage=key(1, COMMIT_B, vintage.source_sha256))),
        "unknown_table": _outcome(plan(table="silver")),
        "unknown_shape": _outcome(plan(shape="graph")),
        "max_rows_0": _outcome(plan(max_rows=0)),
        "max_rows_100001": _outcome(plan(max_rows=100_001)),
        "max_rows_true": _outcome(plan(max_rows=True)),
        "max_rows_below_rows": _outcome(plan(max_rows=5)),
    }

    relational = plans["local_authority_yoy", "relational"]
    regional = plans["geography_year", "relational"]
    document = plans["local_authority_yoy", "document"]
    validate = modules.publish_plan.validate_publishing_plan

    def records(source: Any, index: int, path: str, value: Any) -> Any:
        """``source`` with record ``index``'s field at ``path`` changed."""
        changed = list(source.records)
        changed[index] = _changed(changed[index], path, value)
        return replace(source, records=tuple(changed))

    first = relational.records[0]
    # Validation returns a copy of the plan's records, unchanged.
    results["validated_is_plan"] = {
        "relational": validate(relational, expected_shape="relational") == relational.records,
        "document": validate(document, expected_shape="document") == document.records,
    }
    cases: dict[str, tuple[Any, str]] = {
        "not_a_plan": ("plan", "relational"),
        "wrong_shape": (relational, "document"),
        "bad_pins": (replace(relational, vintage=key(1, "x", "y")), "relational"),
        "schema_version_2": (replace(relational, schema_version=2), "relational"),
        "other_dataset": (replace(relational, dataset_id="other"), "relational"),
        "row_count": (replace(relational, source_rows=5), "relational"),
        "records_list": (replace(relational, records=list(relational.records)), "relational"),
        "bad_artifact_sha256": (
            replace(relational, source_artifact_sha256="X" * 64),
            "relational",
        ),
        "fingerprint": (replace(relational, records_sha256="0" * 64), "relational"),
        "not_a_record": (
            replace(relational, records=("record", *relational.records[1:])),
            "relational",
        ),
        "extra_column": (records(relational, 0, "extra", 1), "relational"),
        "missing_column": (records(relational, 0, "area_name", DROP), "relational"),
        "model_pin": (records(relational, 0, "model_version", 2), "relational"),
        "record_id": (records(relational, 0, "record_id", "X"), "relational"),
        "reference_date_text": (records(relational, 0, "reference_date", 20220401), "relational"),
        "reference_date_invalid": (
            records(relational, 0, "reference_date", "2022-02-30"),
            "relational",
        ),
        "reference_date_basic": (
            records(relational, 0, "reference_date", "20220401"),
            "relational",
        ),
        "non_finite": (records(relational, 0, "weekly_pay_gbp", float("inf")), "relational"),
        "nullable_missing": (records(relational, 0, "area_name", None), "relational"),
        "wrong_type": (records(relational, 0, "pay_year", "2022"), "relational"),
        "boolean_count": (records(regional, 0, "areas_total", True), "relational"),
        "provenance": (records(relational, 0, "registry_commit", COMMIT_B), "relational"),
        "missing_key": (records(relational, 0, "area_code", ""), "relational"),
        "area_counts": (records(regional, 0, "areas_total", 99), "relational"),
        "changed_value": (records(relational, 0, "weekly_pay_gbp", 101.0), "relational"),
        "changed_key": (records(regional, 0, "pay_year", 2021), "relational"),
        "duplicate": (
            replace(
                relational,
                records=(*relational.records, first),
                source_rows=relational.source_rows + 1,
            ),
            "relational",
        ),
        "document_fields": (records(document, 0, "extra", 1), "document"),
        "document_vintage": (records(document, 0, "vintage.model_version", 2), "document"),
        "document_vintage_type": (records(document, 0, "vintage.model_version", 1.0), "document"),
        "document_table": (records(document, 0, "table", "geography_year"), "document"),
        "document_data": (records(document, 0, "data.extra", 1), "document"),
        "document_value": (records(document, 0, "data.weekly_pay_gbp", 1.5), "document"),
    }
    results["validation_refusals"] = {
        name: _outcome(partial(validate, source, expected_shape=shape))
        for name, (source, shape) in cases.items()
    }
    # A Gold file that no longer matches its curation receipt invalidates every plan.
    artifact = next((root / "gold").rglob("local_authority_yoy.parquet"))
    artifact.write_bytes(artifact.read_bytes() + b"\0")
    results["changed_gold_file"] = _outcome(plan())
    return results


def plan_cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The plan command's JSON and its refusals."""
    neutral = _Neutral(scratch)
    root, vintage = _curated(modules, scratch)

    def run(*flags: str, commit: str = COMMIT_A, sha256: str = vintage.source_sha256) -> Any:
        argv = ["--data-root", str(root), "--registry-commit", commit]
        argv += ["--source-sha256", sha256, *flags]
        return _captured(partial(modules.publish_plan_cli.main, argv), neutral)

    return {
        "geography_year_relational": run("--table", "geography_year", "--shape", "relational"),
        "local_authority_yoy_document": run(
            "--table", "local_authority_yoy", "--shape", "document", "--max-rows", "6"
        ),
        "max_rows_below_rows": run(
            "--table", "local_authority_yoy", "--shape", "document", "--max-rows", "5"
        ),
        "max_rows_0": run("--table", "geography_year", "--shape", "relational", "--max-rows", "0"),
        "uncurated_vintage": run(
            "--table", "geography_year", "--shape", "relational", commit=COMMIT_B
        ),
        "bad_sha256": run("--table", "geography_year", "--shape", "relational", sha256="x"),
    }


def sinks_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The DDL, upserts and documents the sinks issue, their receipts, and every refusal."""
    root, vintage = _curated(modules, scratch)
    sinks = modules.publish_sinks
    tables = ("geography_year", "local_authority_yoy")
    results: dict[str, Any] = {
        "schema_sql": {table: sinks.postgres_schema_sql(table) for table in tables},
        "upsert_sql": {table: sinks.postgres_upsert_sql(table) for table in tables},
        "service_tables": _plain(sinks.postgres_service_tables()),
        "unknown_table": {
            "schema_sql": _outcome(partial(sinks.postgres_schema_sql, "silver")),
            "upsert_sql": _outcome(partial(sinks.postgres_upsert_sql, "silver")),
        },
    }
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    regional = _plan(modules, root, vintage, "geography_year", "relational")
    document = _plan(modules, root, vintage, "local_authority_yoy", "document")

    def postgres(plan: Any, connection: _Postgres, **options: Any) -> dict[str, Any]:
        receipt = _outcome(partial(sinks.publish_postgres, plan, connection, **options))
        return {"receipt": receipt, "calls": connection.calls}

    def mongodb(plan: Any, collection: _Mongo) -> dict[str, Any]:
        receipt = _outcome(partial(sinks.publish_mongodb, plan, collection))
        return {"receipt": receipt, "calls": collection.calls}

    autocommit = _Postgres()
    autocommit.autocommit = True
    results["postgresql"] = {
        "batches_of_4": postgres(relational, _Postgres(full=True), batch_size=4),
        "geography_year": postgres(regional, _Postgres(full=True)),
        "batch_size_0": postgres(relational, _Postgres(), batch_size=0),
        "batch_size_5001": postgres(relational, _Postgres(), batch_size=5001),
        "batch_size_true": postgres(relational, _Postgres(), batch_size=True),
        "document_plan": postgres(document, _Postgres()),
        "autocommit": postgres(relational, autocommit),
        "schema_fails": postgres(relational, _Postgres(fail="execute")),
        "cursor_fails": postgres(relational, _Postgres(fail="cursor")),
        "upsert_fails": postgres(relational, _Postgres(fail="executemany")),
        "cursor_close_fails": postgres(relational, _Postgres(fail="cursor.close")),
        "commit_fails": postgres(relational, _Postgres(fail="commit")),
        "rollback_fails": postgres(relational, _Postgres(fail="rollback")),
    }
    results["postgresql"]["commit_and_rollback_fail"] = postgres(
        relational, _Postgres(fail="commit rollback")
    )
    results["mongodb"] = {
        "documents": mongodb(document, _Mongo(full=True)),
        "relational_plan": mongodb(relational, _Mongo()),
        "unacknowledged": mongodb(document, _Mongo(acknowledged=False)),
        "replace_fails": mongodb(document, _Mongo(fail="replace_one")),
    }
    return results


def reconcile_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Reconciliation reports, the queries behind them, sink fingerprints, and every refusal."""
    root, vintage = _curated(modules, scratch)
    sinks, reconcile = modules.publish_sinks, modules.publish_reconcile
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    regional = _plan(modules, root, vintage, "geography_year", "relational")
    document = _plan(modules, root, vintage, "geography_year", "document")
    results: dict[str, Any] = {
        "fingerprints": {
            "postgresql local_authority_yoy": reconcile.expected_sink_fingerprint(
                relational, sink="postgresql"
            ),
            "postgresql geography_year": reconcile.expected_sink_fingerprint(
                regional, sink="postgresql"
            ),
            "mongodb geography_year": reconcile.expected_sink_fingerprint(document, sink="mongodb"),
            "wrong_shape": _outcome(
                partial(reconcile.expected_sink_fingerprint, document, sink="postgresql")
            ),
            "unknown_sink": _outcome(
                partial(reconcile.expected_sink_fingerprint, document, sink="sqlite")
            ),
        }
    }

    def postgres(plan: Any, **options: Any) -> dict[str, Any]:
        connection = _Postgres(full=True, **options)
        sinks.publish_postgres(plan, connection)
        connection.calls.clear()
        report = _outcome(partial(reconcile.reconcile_postgres, plan, connection))
        return {"report": report, "calls": connection.calls}

    def mongodb(plan: Any, **options: Any) -> dict[str, Any]:
        collection = _Mongo(full=True, **options)
        sinks.publish_mongodb(plan, collection)
        collection.calls.clear()
        report = _outcome(partial(reconcile.reconcile_mongodb, plan, collection))
        return {"report": report, "calls": collection.calls}

    results["postgresql"] = {
        "matching": postgres(relational),
        "geography_year": postgres(regional),
        "drifted": postgres(relational, tamper=_drift_rows),
        "select_fails": postgres(relational, fail="select"),
    }
    results["mongodb"] = {
        "matching": mongodb(document),
        "drifted": mongodb(document, tamper=_drift_documents),
        "find_fails": mongodb(document, fail="find"),
    }
    expected = reconcile.validate_publishing_plan(relational, expected_shape="relational")
    names = list(expected[0])
    good = [tuple(record[name] for name in names) for record in expected]

    def rows(change: Callable[[list[Any]], Any]) -> Any:
        changed = copy.deepcopy(good)
        change(changed)
        return _outcome(partial(reconcile.reconcile_postgres, relational, _Rows(changed)))

    def at(index: int, column: str, value: Any) -> Callable[[list[Any]], None]:
        def change(changed: list[Any]) -> None:
            row = list(changed[index])
            row[names.index(column)] = value
            changed[index] = tuple(row)

        return change

    results["postgresql_rows"] = {
        "as_driver_returns": rows(at(0, "reference_date", date.fromisoformat("2022-04-01"))),
        "integer_measure": rows(at(0, "weekly_pay_gbp", 100)),
        "large_integer_measure": rows(at(0, "weekly_pay_gbp", 2**53 + 1)),
        "list_row": rows(lambda changed: changed.__setitem__(0, list(changed[0]))),
        "short_row": rows(lambda changed: changed.__setitem__(0, changed[0][:-1])),
        "non_finite": rows(at(0, "weekly_pay_gbp", float("nan"))),
        "date_elsewhere": rows(at(0, "area_name", date(2022, 4, 1))),
        "unsupported_type": rows(at(0, "area_name", b"Area A")),
        "invalid_id": rows(at(0, "record_id", "X")),
        "duplicate_id": rows(lambda changed: changed.append(changed[0])),
    }
    documents = [
        copy.deepcopy(record)
        for record in reconcile.validate_publishing_plan(document, expected_shape="document")
    ]

    def found(change: Callable[[list[Any]], Any]) -> Any:
        changed = copy.deepcopy(documents)
        change(changed)
        return _outcome(partial(reconcile.reconcile_mongodb, document, _Documents(changed)))

    results["mongodb_documents"] = {
        "non_text_key": found(lambda changed: changed[0].__setitem__(1, "x")),
        "non_finite": found(lambda changed: changed[0]["data"].__setitem__("pay_year", -math.inf)),
        "unsupported_type": found(lambda changed: changed[0].__setitem__("note", {1, 2})),
        "date_value": found(lambda changed: changed[0].__setitem__("note", date(2022, 4, 1))),
        "list_value": found(lambda changed: changed[0].__setitem__("note", [1, "a", None])),
        "not_a_document": found(lambda changed: changed.__setitem__(0, ["x"])),
        "invalid_id": found(lambda changed: changed[0].__setitem__("_id", 1)),
        "duplicate_id": found(lambda changed: changed.append(changed[0])),
        "type_changed": found(lambda changed: changed[0]["data"].__setitem__("pay_year", 2022.0)),
    }
    return results


def gate_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Accepted publications, publish-then-accept, and every refusal of the gate."""
    root, vintage = _curated(modules, scratch)
    gate, key = modules.publish_gate, modules.catalog.VintageKey
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    document = _plan(modules, root, vintage, "geography_year", "document")
    receipt, report = _attempt(modules, relational)
    document_receipt, document_report = _attempt(modules, document)
    _, drifted = _attempt(modules, relational, drift=True)
    accept = gate.accept_publication
    results: dict[str, Any] = {
        "postgresql": _outcome(partial(accept, relational, receipt, report)),
        "mongodb": _outcome(partial(accept, document, document_receipt, document_report)),
    }
    other = key(1, COMMIT_B, vintage.source_sha256)
    cases = {
        "unknown_sink": (relational, replace(receipt, sink="sqlite"), report),
        "invalid_plan": (replace(relational, records_sha256="0" * 64), receipt, report),
        "receipt_table": (relational, replace(receipt, table="geography_year"), report),
        "receipt_vintage": (relational, replace(receipt, vintage=other), report),
        "receipt_count": (relational, replace(receipt, records_applied=5), report),
        "receipt_count_type": (relational, replace(receipt, records_applied=6.0), report),
        "receipt_fingerprint": (relational, replace(receipt, records_sha256="0" * 64), report),
        "report_sink": (relational, receipt, replace(report, sink="mongodb")),
        "report_table": (relational, receipt, replace(report, table="geography_year")),
        "report_vintage": (relational, receipt, replace(report, vintage=other)),
        "report_plan": (relational, receipt, replace(report, source_plan_sha256="0" * 64)),
        "report_expected_count": (relational, receipt, replace(report, expected_count=5)),
        "report_observed_count": (relational, receipt, replace(report, observed_count=7)),
        "report_count_type": (relational, receipt, replace(report, observed_count=True)),
        "not_passed": (relational, receipt, replace(report, passed=False)),
        "passed_one": (relational, receipt, replace(report, passed=1)),
        "missing_ids": (relational, receipt, replace(report, missing_ids=("f" * 64,))),
        "unexpected_ids": (relational, receipt, replace(report, unexpected_ids=("f" * 64,))),
        "changed_fields": (
            relational,
            receipt,
            replace(report, changed_fields={"f" * 64: ("pay_year",)}),
        ),
        "agreeing_wrong_hashes": (
            relational,
            receipt,
            replace(report, expected_sink_sha256="0" * 64, observed_sink_sha256="0" * 64),
        ),
        "observed_hash": (relational, receipt, replace(report, observed_sink_sha256="0" * 64)),
        "drifted": (relational, receipt, replace(drifted, observed_count=6)),
        "mixed_sinks": (relational, document_receipt, document_report),
    }
    results["refusals"] = {
        name: _outcome(partial(accept, *evidence)) for name, evidence in cases.items()
    }
    writer = _Postgres()
    results["publish_and_accept_postgres"] = {
        "acceptance": _outcome(
            partial(gate.publish_and_accept_postgres, relational, writer=writer, reader=writer)
        ),
        "calls": writer.calls,
    }
    drifting = _Postgres(tamper=_drift_rows)
    results["publish_and_accept_postgres_drifted"] = _outcome(
        partial(
            gate.publish_and_accept_postgres,
            relational,
            writer=drifting,
            reader=drifting,
            batch_size=2,
        )
    )
    collection = _Mongo()
    results["publish_and_accept_mongodb"] = {
        "acceptance": _outcome(
            partial(gate.publish_and_accept_mongodb, document, writer=collection, reader=collection)
        ),
        "calls": collection.calls,
    }
    drifting_collection = _Mongo(tamper=_drift_documents)
    results["publish_and_accept_mongodb_drifted"] = _outcome(
        partial(
            gate.publish_and_accept_mongodb,
            document,
            writer=drifting_collection,
            reader=drifting_collection,
        )
    )
    return results


def evidence_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Evidence bundles, their bytes and identity, operator summaries, and every refusal of
    the evidence checks."""
    root, vintage = _curated(modules, scratch)
    evidence = modules.publish_evidence
    relational = _plan(modules, root, vintage, "geography_year", "relational")
    document = _plan(modules, root, vintage, "local_authority_yoy", "document")
    records = {
        "accepted_postgresql": _evidence(modules, relational, 101),
        "accepted_mongodb_target": _evidence(modules, document, 102, target_id=TARGET),
        "rejected_postgresql": _evidence(modules, relational, 103, outcome="rejected"),
        "failed_mongodb": _evidence(modules, document, 104, outcome="failed"),
        "rejected_mongodb_target": _evidence(
            modules, document, 105, outcome="rejected", target_id=TARGET
        ),
    }
    results: dict[str, Any] = {
        "records": {
            name: {
                "payload": record.payload.decode("utf-8"),
                "record_sha256": record.record_sha256,
                "exit_code": record.exit_code,
                "cli_result": record.cli_result(replayed=False),
                "replayed": record.cli_result(replayed=True)["evidence"],
                "to_dict_is_payload": evidence._canonical(record.to_dict()) == record.payload,
            }
            for name, record in records.items()
        }
    }
    results["target_ids"] = {
        repr(value): _outcome(partial(evidence.validate_target_id, value))
        for value in ("a", "a" * 64, "a" * 65, "example_target-1", "Example", "1a", "a b", "", 1)
    }
    results["attempt_ids"] = {
        repr(value): _outcome(partial(evidence.validate_attempt_id, value))
        for value in (
            _attempt_id(1),
            _attempt_id(1).upper(),
            _attempt_id(1).replace("-", ""),
            "{" + _attempt_id(1) + "}",
            "not-a-uuid",
            None,
        )
    }
    pins = {"model_version": 1, "registry_commit": COMMIT_A, "source_sha256": "c" * 64}
    selections = {
        "valid": {"sink": "mongodb", "table": "geography_year", "vintage": pins},
        "with_target": {
            "sink": "postgresql",
            "table": "geography_year",
            "vintage": pins,
            "target_id": TARGET,
        },
        "unknown_sink": {"sink": "sqlite", "table": "geography_year", "vintage": pins},
        "unknown_table": {"sink": "mongodb", "table": "silver", "vintage": pins},
        "vintage_fields": {
            "sink": "mongodb",
            "table": "geography_year",
            "vintage": {**pins, "extra": 1},
        },
        "model_version_true": {
            "sink": "mongodb",
            "table": "geography_year",
            "vintage": {**pins, "model_version": True},
        },
        "short_commit": {
            "sink": "mongodb",
            "table": "geography_year",
            "vintage": {**pins, "registry_commit": "a" * 39},
        },
        "upper_case_sha256": {
            "sink": "mongodb",
            "table": "geography_year",
            "vintage": {**pins, "source_sha256": "C" * 64},
        },
        "bad_target": {
            "sink": "mongodb",
            "table": "geography_year",
            "vintage": pins,
            "target_id": "Bad",
        },
    }
    results["selections"] = {
        name: _outcome(partial(evidence.validate_publication_selection, **arguments))
        for name, arguments in selections.items()
    }
    receipt, report = _attempt(modules, relational)
    _, document_report = _attempt(modules, document)

    def build(**changes: Any) -> Any:
        arguments = {
            "sink": "postgresql",
            "attempt_id": _attempt_id(1),
            "started_at": AT,
            "ended_at": AT + timedelta(seconds=30),
            "receipt": receipt,
            "report": report,
            "failure_code": None,
            "target_id": None,
            **changes,
        }
        return partial(evidence._build, relational, **arguments)

    results["build_refusals"] = {
        "no_write_receipt": _outcome(build(receipt=None)),
        "no_read_back": _outcome(build(report=None)),
        "unknown_failure": _outcome(build(failure_code="timeout")),
        "claimed_rejection": _outcome(build(failure_code="acceptance_rejected")),
        "other_report": _outcome(build(report=document_report)),
        "other_report_count": _outcome(build(report=replace(report, expected_count=5))),
        "bad_target": _outcome(build(target_id="Bad")),
        "bad_attempt": _outcome(build(attempt_id="not-a-uuid")),
        "ended_before_started": _outcome(build(ended_at=AT - timedelta(seconds=1))),
        "naive_times": _outcome(
            build(started_at=datetime(2026, 12, 6), ended_at=datetime(2026, 12, 6, 0, 1))
        ),
        "failure_with_evidence": _outcome(build(failure_code="database_error")),
        "configuration_error": _outcome(
            lambda: build(
                failure_code="configuration_error", receipt=None, report=None
            )().to_dict()["failure_code"]
        ),
    }
    accepted = json.loads(records["accepted_postgresql"].payload)
    labelled = json.loads(records["accepted_mongodb_target"].payload)
    rejected = json.loads(records["rejected_postgresql"].payload)
    failed = json.loads(records["failed_mongodb"].payload)
    started, ended = accepted["started_at"], accepted["ended_at"]
    mutations: dict[str, tuple[dict[str, Any], str, Any]] = {
        "schema_version_3": (accepted, "schema_version", 3),
        "schema_version_true": (accepted, "schema_version", True),
        "schema_version_text": (accepted, "schema_version", "1"),
        "missing_field": (accepted, "outcome", DROP),
        "extra_field": (accepted, "extra", 1),
        "target_in_schema_1": (accepted, "target_id", TARGET),
        "no_target_in_schema_2": (labelled, "target_id", DROP),
        "bad_target": (labelled, "target_id", "Bad"),
        "other_pipeline": (accepted, "pipeline_name", "other"),
        "manifest_status": (accepted, "status", "succeeded"),
        "bad_attempt": (accepted, "run_id", "not-a-uuid"),
        "naive_started_at": (accepted, "started_at", started.removesuffix("+00:00")),
        "offset_started_at": (accepted, "started_at", started.replace("+00:00", "+01:00")),
        "z_started_at": (accepted, "started_at", started.replace("+00:00", "Z")),
        "ended_before_started": (
            accepted,
            "started_at",
            (datetime.fromisoformat(ended) + timedelta(minutes=1)).isoformat(),
        ),
        "created_at": (accepted, "created_at", started),
        "integer_duration": (accepted, "duration_seconds", 30),
        "wrong_duration": (accepted, "duration_seconds", 31.0),
        "unknown_sink": (accepted, "sink", "sqlite"),
        "vintage_model": (accepted, "vintage.model_version", 2),
        "vintage_sha256": (accepted, "vintage.source_sha256", "X" * 64),
        "source": (accepted, "source", "sha256:" + "0" * 64),
        "output": (accepted, "output", "postgresql:ons_pay_other"),
        "count_fields": (accepted, "counts.extra", 1),
        "negative_source_count": (accepted, "counts.source", -1),
        "large_source_count": (accepted, "counts.source", 100_001),
        "applied_count": (accepted, "counts.applied", 4),
        "observed_count_type": (accepted, "counts.observed", 5.0),
        "fingerprint_fields": (accepted, "fingerprints.extra", "0" * 64),
        "plan_fingerprint": (accepted, "fingerprints.source_plan_sha256", "X"),
        "observed_fingerprint": (accepted, "fingerprints.observed_sink_sha256", None),
        "receipt_fields": (accepted, "receipt.extra", 1),
        "receipt_sink": (accepted, "receipt.sink", "mongodb"),
        "receipt_count": (accepted, "receipt.records_applied", 4),
        "receipt_fingerprint": (accepted, "receipt.records_sha256", "0" * 64),
        "row_count": (accepted, "row_count", 4),
        "reconciliation_fields": (accepted, "reconciliation.extra", 0),
        "missing_count": (accepted, "reconciliation.missing_count", 1),
        "changed_counts": (accepted, "reconciliation.changed_record_count", 1),
        "changed_field_count": (accepted, "reconciliation.changed_field_count", 1),
        "passed_one": (accepted, "reconciliation.passed", 1),
        "verdict": (accepted, "reconciliation.passed", False),
        "no_reconciliation": (accepted, "reconciliation", None),
        "unknown_outcome": (accepted, "outcome", "pending"),
        "acceptance_fields": (accepted, "acceptance.extra", 1),
        "acceptance_count": (accepted, "acceptance.records_accepted", 4),
        "acceptance_status": (accepted, "acceptance.status", "rejected"),
        "accepted_failure_code": (accepted, "failure_code", "database_error"),
        "rejected_acceptance": (rejected, "acceptance", accepted["acceptance"]),
        "rejected_failure_code": (rejected, "failure_code", "database_error"),
        "rejected_without_receipt": (rejected, "receipt", None),
        "failed_unknown_code": (failed, "failure_code", "timeout"),
        "failed_without_code": (failed, "failure_code", None),
        "failed_claimed_rejection": (failed, "failure_code", "acceptance_rejected"),
        "failed_observed": (failed, "counts.observed", 6),
    }
    results["validation_refusals"] = {
        name: _outcome(partial(evidence._validate, _changed(record, path, value)))
        for name, (record, path, value) in mutations.items()
    }
    results["validation_refusals"]["not_an_object"] = _outcome(partial(evidence._validate, []))
    return results


def archive_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The evidence archive: what it records and returns, the files it writes, and every
    refusal."""
    root, vintage = _curated(modules, scratch)
    evidence = modules.publish_evidence
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    document = _plan(modules, root, vintage, "geography_year", "document")
    data = scratch / "archive"
    archive = evidence.PublicationArchive(data)
    results: dict[str, Any] = {
        "empty_history": _outcome(archive.history),
        "nothing_created": not data.exists(),
        "prepare_new": _outcome(
            partial(archive.prepare, relational, sink="postgresql", attempt_id=_attempt_id(1))
        ),
    }
    receipt, report = _attempt(modules, relational)
    _, drifted = _attempt(modules, relational, drift=True)

    def record(plan: Any = relational, number: int = 1, **changes: Any) -> Any:
        arguments = {
            "sink": _sink(plan),
            "attempt_id": _attempt_id(number),
            "started_at": AT + timedelta(minutes=number),
            "ended_at": AT + timedelta(minutes=number, seconds=30),
            "receipt": receipt,
            "report": report,
            **changes,
        }
        return lambda: archive.record(plan, **arguments).record_sha256

    results["recorded"] = {
        "accepted": _outcome(record()),
        "accepted_again": _outcome(record()),
        "rejected_target": _outcome(record(number=2, report=drifted, target_id=TARGET)),
        "failed_document": _outcome(
            record(document, 3, receipt=None, report=None, failure_code="configuration_error")
        ),
        "failed_target": _outcome(
            record(
                number=4, receipt=None, report=None, failure_code="database_error", target_id=TARGET
            )
        ),
    }
    results["record_refusals"] = {
        "different_outcome": _outcome(
            record(receipt=None, report=None, failure_code="database_error")
        ),
        "different_times": _outcome(record(ended_at=AT + timedelta(minutes=1, seconds=31))),
        "unknown_failure": _outcome(record(number=5, failure_code="timeout")),
        "no_read_back": _outcome(record(number=5, report=None)),
        "bad_attempt": _outcome(record(number=5, attempt_id="not-a-uuid")),
        "bad_target": _outcome(record(number=5, target_id="Bad")),
    }
    results["prepare"] = {
        "existing": _outcome(
            lambda: (
                archive.prepare(
                    relational, sink="postgresql", attempt_id=_attempt_id(1)
                ).record_sha256
            )
        ),
        "existing_with_target": _outcome(
            lambda: (
                archive.prepare(
                    relational, sink="postgresql", attempt_id=_attempt_id(2), target_id=TARGET
                ).record_sha256
            )
        ),
        "other_publication": _outcome(
            partial(archive.prepare, document, sink="mongodb", attempt_id=_attempt_id(1))
        ),
        "other_target": _outcome(
            partial(archive.prepare, relational, sink="postgresql", attempt_id=_attempt_id(2))
        ),
        "bad_attempt": _outcome(
            partial(archive.prepare, relational, sink="postgresql", attempt_id="1")
        ),
        "bad_target": _outcome(
            partial(
                archive.prepare,
                relational,
                sink="postgresql",
                attempt_id=_attempt_id(9),
                target_id="Bad",
            )
        ),
    }
    results["files"] = _archive(data)

    def shas(records: Any) -> list[str]:
        return [item.record_sha256 for item in records]

    results["history"] = {
        "all": _outcome(lambda: shas(archive.history())),
        "last_2": _outcome(lambda: shas(archive.history(last=2))),
        "target": _outcome(lambda: shas(archive.history(target_id=TARGET))),
        "last_0": _outcome(partial(archive.history, last=0)),
        "last_10001": _outcome(partial(archive.history, last=10_001)),
        "last_true": _outcome(partial(archive.history, last=True)),
        "bad_target": _outcome(partial(archive.history, target_id="Bad")),
    }
    results["get_attempt"] = {
        "rejected": _outcome(lambda: archive.get_attempt(_attempt_id(2)).record_sha256),
        "unknown": _outcome(partial(archive.get_attempt, _attempt_id(99))),
        "bad": _outcome(partial(archive.get_attempt, "1")),
    }
    pins = {
        "model_version": 1,
        "registry_commit": vintage.registry_commit,
        "source_sha256": vintage.source_sha256,
    }
    results["matching_history"] = {
        "unlabelled": _outcome(
            lambda: shas(
                archive.matching_history(
                    sink="postgresql", table="local_authority_yoy", vintage=pins
                )
            )
        ),
        "labelled": _outcome(
            lambda: shas(
                archive.matching_history(
                    sink="postgresql", table="local_authority_yoy", vintage=pins, target_id=TARGET
                )
            )
        ),
        "other_table": _outcome(
            lambda: shas(
                archive.matching_history(sink="mongodb", table="geography_year", vintage=pins)
            )
        ),
        "bad_selection": _outcome(
            partial(archive.matching_history, sink="sqlite", table="geography_year", vintage=pins)
        ),
    }

    def baseline(plan: Any, number: int, sink: str = "postgresql", **options: Any) -> Any:
        return lambda: (
            archive.accepted_baseline(
                plan, sink=sink, attempt_id=_attempt_id(number), **options
            ).record_sha256
        )

    results["accepted_baseline"] = {
        "accepted": _outcome(baseline(relational, 1)),
        "rejected": _outcome(baseline(relational, 2, target_id=TARGET)),
        "failed": _outcome(baseline(document, 3, "mongodb")),
        "unknown": _outcome(baseline(relational, 99)),
        "other_target": _outcome(baseline(relational, 1, target_id=TARGET)),
        "other_plan": _outcome(baseline(document, 1, "mongodb")),
        "changed_plan": _outcome(baseline(replace(relational, source_artifact_sha256="0" * 64), 1)),
        "bad_target": _outcome(baseline(relational, 1, target_id="Bad")),
    }
    accepted = archive.get_attempt(_attempt_id(1))

    def corrupt(name: str, change: Callable[[Path], Any]) -> Any:
        """The history of a copy of the accepted record's archive after ``change``."""
        directory = scratch / "corrupt" / name / "manifests" / "ons_pay_publication"
        directory.mkdir(parents=True)
        (directory / f"{accepted.record_sha256}.json").write_bytes(accepted.payload)
        change(directory)
        copied = evidence.PublicationArchive(scratch / "corrupt" / name)
        return _outcome(lambda: shas(copied.history()))

    def named(payload: bytes, name: str | None = None) -> Callable[[Path], Any]:
        return lambda directory: (directory / (name or f"{_digest(payload)}.json")).write_bytes(
            payload
        )

    second = _evidence(modules, relational, 1, outcome="failed")
    noncanonical = json.dumps(json.loads(accepted.payload), indent=1).encode("utf-8")
    results["corrupt_archives"] = {
        "work_files_ignored": corrupt(
            "work_files",
            lambda directory: [
                (directory / ".publication.lock").write_bytes(b""),
                (directory / ".publication-example.tmp").write_bytes(b"partial"),
            ],
        ),
        "unknown_entry": corrupt("unknown_entry", named(b"notes", "notes.txt")),
        "wrong_name": corrupt("wrong_name", named(accepted.payload, "0" * 64 + ".json")),
        "not_a_hash_name": corrupt("not_a_hash_name", named(accepted.payload, "record.json")),
        "noncanonical": corrupt("noncanonical", named(noncanonical)),
        "not_json": corrupt("not_json", named(b"{")),
        "invalid_record": corrupt("invalid_record", named(b"{}\n")),
        "too_large": corrupt("too_large", named(b" " * 16_385)),
        "duplicate_attempt": corrupt("duplicate_attempt", named(second.payload)),
        "archive_is_file": _outcome(partial(_file_archive, evidence, scratch)),
    }
    return results


def _file_archive(evidence: Any, scratch: Path) -> Any:
    """The history of an archive whose directory is a file."""
    data = scratch / "file_archive"
    (data / "manifests").mkdir(parents=True)
    (data / "manifests" / "ons_pay_publication").write_bytes(b"")
    return [item.record_sha256 for item in evidence.PublicationArchive(data).history()]


def status_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Publication-status reports and their Prometheus metrics, in every state, and every
    refusal."""
    root, vintage = _curated(modules, scratch)
    status = modules.publication_status
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    document = _plan(modules, root, vintage, "geography_year", "document")
    pins = {
        "model_version": 1,
        "registry_commit": vintage.registry_commit,
        "source_sha256": vintage.source_sha256,
    }
    accepted = _evidence(modules, relational, 1)
    labelled = _evidence(modules, relational, 2, target_id=TARGET)
    rejected = _evidence(modules, relational, 3, outcome="rejected")
    failed = _evidence(modules, relational, 4, outcome="failed")
    same_time = _evidence(modules, relational, 5, ended=AT + timedelta(minutes=4))
    future = _evidence(modules, relational, 6, ended=CHECKED + timedelta(hours=1))
    other = _evidence(modules, document, 7, outcome="failed")
    archives = {
        "no_attempts": (),
        "accepted": (accepted, labelled, other),
        "latest_rejected": (accepted, rejected),
        "latest_failed": (accepted, rejected, failed),
        "ambiguous": (accepted, failed, same_time),
        "future": (accepted, future),
    }
    roots = {name: _store(scratch / name, *records) for name, records in archives.items()}

    def check(name: str, **options: Any) -> Any:
        arguments = {
            "data_root": roots.get(name, scratch / name),
            "sink": "postgresql",
            "table": "local_authority_yoy",
            "vintage": pins,
            "checked_at": CHECKED,
            **options,
        }
        return lambda: status.publication_status(**arguments)

    reports = {
        "no_attempts": check("no_attempts"),
        "accepted": check("accepted", max_age_hours=24),
        "accepted_target": check("accepted", target_id=TARGET),
        "stale": check("accepted", max_age_hours=1),
        "huge_age_limit": check("accepted", max_age_hours=1e308),
        "integer_age_limit": check("accepted", max_age_hours=48),
        "other_table": check("accepted", sink="mongodb", table="geography_year"),
        "latest_rejected": check("latest_rejected"),
        "latest_failed": check("latest_failed", max_age_hours=24),
        "ambiguous": check("ambiguous"),
        "future": check("future"),
        "other_time_zone": check(
            "accepted",
            checked_at=_Clock(2026, 12, 7, 13, 30, tzinfo=timezone(timedelta(hours=1, minutes=30))),
        ),
        "missing_archive": check("missing"),
    }

    def as_dict(function: Callable[[], Any]) -> Any:
        return function().to_dict()

    def as_metrics(function: Callable[[], Any]) -> Any:
        return _metrics(status.format_publication_prometheus(function()))

    metrics = ("no_attempts", "accepted_target", "stale", "huge_age_limit", "ambiguous", "future")
    results: dict[str, Any] = {
        "reports": {name: _outcome(partial(as_dict, check)) for name, check in reports.items()},
        "prometheus": {name: _outcome(partial(as_metrics, reports[name])) for name in metrics},
    }
    corrupt = _store(scratch / "corrupt", accepted)
    (corrupt / "manifests" / "ons_pay_publication" / "notes.txt").write_bytes(b"notes")
    results["refusals"] = {
        "unknown_sink": _outcome(check("accepted", sink="sqlite")),
        "bad_vintage": _outcome(check("accepted", vintage={**pins, "model_version": 2})),
        "bad_target": _outcome(check("accepted", target_id="Bad")),
        "age_0": _outcome(check("accepted", max_age_hours=0)),
        "age_negative": _outcome(check("accepted", max_age_hours=-1.0)),
        "age_infinite": _outcome(check("accepted", max_age_hours=math.inf)),
        "age_nan": _outcome(check("accepted", max_age_hours=float("nan"))),
        "age_true": _outcome(check("accepted", max_age_hours=True)),
        "age_text": _outcome(check("accepted", max_age_hours="1")),
        "age_overflow": _outcome(check("accepted", max_age_hours=10**400)),
        "naive_time": _outcome(check("accepted", checked_at=_Clock(2026, 12, 7, 12))),
        "time_text": _outcome(check("accepted", checked_at="2026-12-07T12:00:00+00:00")),
        "corrupt_archive": _outcome(check("corrupt")),
    }
    return results


def history_cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The history command's JSON and refusals."""
    neutral = _Neutral(scratch)
    root, vintage = _curated(modules, scratch)
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    document = _plan(modules, root, vintage, "geography_year", "document")
    data = _store(
        scratch / "data",
        _evidence(modules, relational, 1),
        _evidence(modules, relational, 2, outcome="rejected", target_id=TARGET),
        _evidence(modules, document, 3, outcome="failed", target_id=TARGET),
    )
    corrupt = _store(scratch / "corrupt", _evidence(modules, relational, 1))
    (corrupt / "manifests" / "ons_pay_publication" / "notes.txt").write_bytes(b"notes")

    def run(*flags: str, data_root: Path = data) -> Any:
        argv = ["--data-root", str(data_root), *flags]
        return _captured(partial(modules.publish_evidence_cli.main, argv), neutral)

    return {
        "all": run(),
        "last_1": run("--last", "1"),
        "target": run("--target-id", TARGET),
        "attempt": run("--attempt-id", _attempt_id(2)),
        "attempt_and_target": run("--attempt-id", _attempt_id(1), "--target-id", TARGET),
        "unknown_attempt": run("--attempt-id", _attempt_id(99)),
        "missing_archive": run(data_root=scratch / "missing"),
        "bad_attempt": run("--attempt-id", "1"),
        "last_0": run("--last", "0"),
        "bad_target": run("--target-id", "Bad"),
        "unknown_flag": run("--sink", "postgresql"),
        "abbreviated_flag": run("--las", "1"),
        "last_text": run("--last", "one"),
        "corrupt_archive": run(data_root=corrupt),
    }


def status_cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The status command's JSON, metrics, textfile and refusals."""
    neutral = _Neutral(scratch)
    root, vintage = _curated(modules, scratch)
    relational = _plan(modules, root, vintage, "local_authority_yoy", "relational")
    accepted = _store(scratch / "accepted", _evidence(modules, relational, 1))
    rejected = _store(
        scratch / "rejected",
        _evidence(modules, relational, 1),
        _evidence(modules, relational, 2, outcome="rejected", target_id=TARGET),
    )
    corrupt = _store(scratch / "corrupt", _evidence(modules, relational, 1))
    (corrupt / "manifests" / "ons_pay_publication" / "notes.txt").write_bytes(b"notes")
    metrics = scratch / "metrics"
    metrics.mkdir()

    def run(*flags: str, data_root: Path = accepted, sha256: str = vintage.source_sha256) -> Any:
        argv = ["--data-root", str(data_root), "--model-version", "1"]
        argv += ["--registry-commit", vintage.registry_commit, "--source-sha256", sha256]
        argv += ["--sink", "postgresql", "--table", "local_authority_yoy", *flags]
        result = _captured(partial(modules.publication_status_cli.main, argv), neutral)
        if "prometheus" in flags and not result["stdout"].startswith("{"):
            result["stdout"] = _metrics(result["stdout"])
        return result

    results = {
        "json": run(),
        "json_fresh": run("--max-age-hours", "48"),
        "json_stale": run("--max-age-hours", "0.5"),
        "prometheus": run("--format", "prometheus", "--max-age-hours", "48"),
        "textfile": run("--format", "prometheus", "--textfile", str(metrics / "publication.prom")),
        "rejected_target": run("--target-id", TARGET, data_root=rejected),
        "rejected_target_prometheus": run(
            "--target-id", TARGET, "--format", "prometheus", data_root=rejected
        ),
        "no_attempts": run(data_root=scratch / "missing"),
    }
    written = (metrics / "publication.prom").read_bytes()
    results["textfile_is_stdout"] = b"\r" not in written and (
        _metrics(written.decode("utf-8")) == results["textfile"]["stdout"]
    )
    results["textfile_entries"] = sorted(path.name for path in metrics.iterdir())
    results["refusals"] = {
        "textfile_without_prometheus": run("--textfile", str(metrics / "other.prom")),
        "textfile_name": run("--format", "prometheus", "--textfile", str(metrics / "other.txt")),
        "textfile_parent": run(
            "--format", "prometheus", "--textfile", str(scratch / "missing" / "a.prom")
        ),
        "bad_sha256": run(sha256="x"),
        "bad_target": run("--target-id", "Bad"),
        "age_0": run("--max-age-hours", "0"),
        "age_nan": run("--max-age-hours", "nan"),
        "age_text": run("--max-age-hours", "soon"),
        "unknown_format": run("--format", "yaml"),
        "abbreviated_flag": run("--max-age", "1"),
        "corrupt_archive": run(data_root=corrupt),
    }
    return results


def publish_cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The publish command: previews, writes and read-backs through injected handles and
    through the clients it opens itself, recorded evidence and baselines, and every refusal."""
    neutral = _Neutral(scratch)
    root, vintage = _curated(modules, scratch)
    data = root
    settings = scratch / "neon-settings.txt"
    settings.write_bytes(
        f"DATABASE_URL={POOLED_DSN}\nDATABASE_URL_UNPOOLED={DSN}\nNEON_AUTH=example\n".encode()
    )
    invalid_settings = scratch / "invalid-settings.txt"
    invalid_settings.write_bytes(b"DATABASE_URL=one\nDATABASE_URL=two\n")
    # What an earlier publication stored, for the read-backs of the clients the command opens.
    rows, documents = _Postgres(), _Mongo()
    sinks = modules.publish_sinks
    sinks.publish_postgres(_plan(modules, root, vintage, "local_authority_yoy", "relational"), rows)
    sinks.publish_mongodb(
        _plan(modules, root, vintage, "local_authority_yoy", "document"), documents
    )

    def run(
        *flags: str,
        sink: str = "postgresql",
        table: str = "local_authority_yoy",
        environ: dict[str, str] | None = None,
        sha256: str = vintage.source_sha256,
        **handles: Any,
    ) -> dict[str, Any]:
        argv = ["--data-root", str(data), "--model-version", "1"]
        argv += ["--registry-commit", vintage.registry_commit, "--source-sha256", sha256]
        argv += ["--table", table, "--sink", sink, *flags]
        main = partial(modules.publish_cli.main, argv, environ=environ or {}, **handles)
        return _captured(main, neutral)

    def owned(
        client: Any, *flags: str, missing: bool = False, fail: bool = False, **options: Any
    ) -> dict[str, Any]:
        with _drivers(modules, client, missing=missing, fail=fail):
            result = run(*flags, **options)
        return {**result, "calls": client.calls, **_read_only(client)}

    def injected(client: Any, *flags: str, **options: Any) -> dict[str, Any]:
        name = "postgres_connection" if isinstance(client, _Postgres) else "mongo_collection"
        with _drivers(modules, client):
            result = run(*flags, **options, **{name: client})
        return {**result, "calls": client.calls}

    results: dict[str, Any] = {}
    results["preview"] = {
        "postgresql": owned(_Postgres()),
        "mongodb_target": owned(
            _Mongo(), "--target-id", TARGET, sink="mongodb", table="geography_year"
        ),
        "postgresql_injected": injected(_Postgres()),
    }
    connection = _Postgres()
    collection = _Mongo()
    results["injected"] = {
        "apply_postgresql": injected(connection, "--apply"),
        "verify_postgresql": injected(_shared(connection), "--verify"),
        "verify_postgresql_drifted": injected(_shared(connection, tamper=_drift_rows), "--verify"),
        "apply_mongodb": injected(collection, "--apply", sink="mongodb", table="geography_year"),
        "verify_mongodb": injected(
            _shared(collection), "--verify", sink="mongodb", table="geography_year"
        ),
        "verify_mongodb_malformed": injected(
            _shared(collection, tamper=_malformed_documents),
            "--verify",
            sink="mongodb",
            table="geography_year",
        ),
        "apply_postgresql_drifted": injected(_Postgres(tamper=_drift_rows), "--apply"),
        "apply_postgresql_fails": injected(_Postgres(fail="executemany"), "--apply"),
        "verify_postgresql_fails": injected(_Postgres(fail="select"), "--verify"),
        "apply_mongodb_unacknowledged": injected(
            _Mongo(acknowledged=False), "--apply", sink="mongodb", table="geography_year"
        ),
        "mongodb_handle_for_postgresql": run("--apply", mongo_collection=_Mongo()),
        "postgresql_handle_for_mongodb": run(
            "--apply", sink="mongodb", postgres_connection=_Postgres()
        ),
    }
    dsn = {"ONS_PAY_POSTGRES_DSN": DSN, "DATABASE_URL_UNPOOLED": "x", "DATABASE_URL": "y"}
    mongo = {"ONS_PAY_MONGODB_URI": MONGODB_URI, "ONS_PAY_MONGODB_DATABASE": DATABASE}
    timeouts = ("--statement-timeout-ms", "5000", "--lock-timeout-ms", "1000")
    results["owned"] = {
        "apply_postgresql_timeouts": owned(_Postgres(), "--apply", *timeouts, environ=dsn),
        "verify_postgresql_unpooled": owned(
            _shared(rows),
            "--verify",
            "--statement-timeout-ms",
            "2147483647",
            environ={"DATABASE_URL_UNPOOLED": DSN, "DATABASE_URL": POOLED_DSN},
        ),
        "verify_postgresql_pooled": owned(
            _shared(rows), "--verify", environ={"DATABASE_URL": POOLED_DSN}
        ),
        "env_file": owned(_shared(rows), "--verify", "--env-file", str(settings)),
        "environment_before_env_file": owned(
            _shared(rows),
            "--verify",
            "--env-file",
            str(settings),
            environ={"DATABASE_URL": POOLED_DSN},
        ),
        "blank_environment": owned(
            _shared(rows),
            "--verify",
            "--env-file",
            str(settings),
            environ={"ONS_PAY_POSTGRES_DSN": " "},
        ),
        "invalid_env_file": owned(_Postgres(), "--verify", "--env-file", str(invalid_settings)),
        "missing_env_file": owned(
            _Postgres(), "--verify", "--env-file", str(scratch / "missing.txt")
        ),
        "no_postgresql_settings": owned(_Postgres(), "--apply"),
        "apply_mongodb": owned(
            _Mongo(), "--apply", sink="mongodb", table="geography_year", environ=mongo
        ),
        "verify_mongodb": owned(_shared(documents), "--verify", sink="mongodb", environ=mongo),
        "no_mongodb_uri": owned(
            _Mongo(), "--apply", sink="mongodb", environ={"ONS_PAY_MONGODB_DATABASE": DATABASE}
        ),
        "no_mongodb_database": owned(
            _Mongo(), "--apply", sink="mongodb", environ={"ONS_PAY_MONGODB_URI": MONGODB_URI}
        ),
        "missing_psycopg": owned(_Postgres(), "--apply", missing=True, environ=dsn),
        "missing_pymongo": owned(_Mongo(), "--verify", missing=True, sink="mongodb", environ=mongo),
        "connect_fails": owned(_Postgres(), "--apply", fail=True, environ=dsn),
        "mongodb_client_fails": owned(
            _Mongo(), "--apply", fail=True, sink="mongodb", environ=mongo
        ),
        "configure_fails": owned(_Postgres(fail="set_config"), "--apply", *timeouts, environ=dsn),
        "select_collection_fails": owned(
            _Mongo(fail="select"), "--apply", sink="mongodb", environ=mongo
        ),
        "close_fails": owned(_Postgres(fail="close"), "--apply", environ=dsn),
        "close_fails_after_error": owned(
            _Postgres(fail="close", tamper=_drift_rows), "--apply", environ=dsn
        ),
    }
    record = ("--apply", "--record-evidence")
    results["evidence"] = {
        "accepted": injected(_Postgres(), *record, "--attempt-id", _attempt_id(101)),
        "replayed": injected(_Postgres(), *record, "--attempt-id", _attempt_id(101)),
        "generated_attempt": injected(_Postgres(), *record, "--target-id", TARGET),
        "failed": injected(
            _Postgres(fail="executemany"), *record, "--attempt-id", _attempt_id(102)
        ),
        "failed_replayed": injected(_Postgres(), *record, "--attempt-id", _attempt_id(102)),
        "rejected": injected(
            _Postgres(tamper=_drift_rows), *record, "--attempt-id", _attempt_id(103)
        ),
        "configuration_error": owned(_Postgres(), *record, "--attempt-id", _attempt_id(104)),
        "mongodb_target": injected(
            _Mongo(),
            *record,
            "--attempt-id",
            _attempt_id(105),
            "--target-id",
            TARGET,
            sink="mongodb",
            table="geography_year",
        ),
        "attempt_of_other_publication": injected(
            _Postgres(), *record, "--attempt-id", _attempt_id(101), table="geography_year"
        ),
        "attempt_of_other_target": injected(
            _Postgres(), *record, "--attempt-id", _attempt_id(101), "--target-id", TARGET
        ),
        "source_invalid": injected(
            _Postgres(), *record, "--attempt-id", _attempt_id(106), sha256="c" * 64
        ),
    }
    results["evidence"]["archive"] = _archive(data)
    verified = _Postgres()
    modules.publish_sinks.publish_postgres(
        _plan(modules, root, vintage, "local_authority_yoy", "relational"), verified
    )
    verified.calls.clear()
    results["baseline"] = {
        "accepted": injected(
            _shared(verified), "--verify", "--baseline-attempt-id", _attempt_id(101)
        ),
        "accepted_drifted": injected(
            _shared(verified, tamper=_drift_rows),
            "--verify",
            "--baseline-attempt-id",
            _attempt_id(101),
        ),
        "rejected": injected(
            _shared(verified), "--verify", "--baseline-attempt-id", _attempt_id(103)
        ),
        "unknown": injected(
            _shared(verified), "--verify", "--baseline-attempt-id", _attempt_id(199)
        ),
        "other_target": injected(
            _shared(verified),
            "--verify",
            "--baseline-attempt-id",
            _attempt_id(101),
            "--target-id",
            TARGET,
        ),
    }
    with _patched(modules.publish_cli, _source_plan=_no_analytics):
        results["no_analytics"] = run("--verify", environ=dsn)
    results["source_refusals"] = {
        "uncurated_vintage": owned(_Postgres(), "--apply", sha256="c" * 64, environ=dsn),
        "max_rows_below_rows": owned(_Postgres(), "--apply", "--max-rows", "5", environ=dsn),
        "max_rows_0": owned(_Postgres(), "--max-rows", "0"),
        "bad_sha256": owned(_Postgres(), sha256="x"),
    }
    results["argument_refusals"] = {
        "bad_target": owned(_Postgres(), "--target-id", "Bad"),
        "env_file_for_mongodb": owned(
            _Mongo(), "--env-file", str(settings), sink="mongodb", environ=mongo
        ),
        "timeouts_for_mongodb": owned(
            _Mongo(), "--statement-timeout-ms", "1", sink="mongodb", environ=mongo
        ),
        "timeout_0": owned(_Postgres(), "--lock-timeout-ms", "0", environ=dsn),
        "timeout_too_large": owned(
            _Postgres(), "--statement-timeout-ms", "2147483648", environ=dsn
        ),
        "timeouts_with_injected_handle": injected(
            _Postgres(), "--apply", "--statement-timeout-ms", "5"
        ),
        "timeouts_with_injected_preview": injected(_Postgres(), "--statement-timeout-ms", "5"),
        "record_without_apply": owned(_Postgres(), "--verify", "--record-evidence"),
        "attempt_without_record": owned(
            _Postgres(), "--apply", "--attempt-id", _attempt_id(1), environ=dsn
        ),
        "baseline_without_verify": owned(
            _Postgres(), "--apply", "--baseline-attempt-id", _attempt_id(1), environ=dsn
        ),
        "attempt_not_canonical": owned(
            _Postgres(), *record, "--attempt-id", _attempt_id(171).upper(), environ=dsn
        ),
        "baseline_not_canonical": owned(
            _Postgres(), "--verify", "--baseline-attempt-id", "1", environ=dsn
        ),
        "apply_and_verify": owned(_Postgres(), "--apply", "--verify", environ=dsn),
        "abbreviated_flag": owned(_Postgres(), "--app", environ=dsn),
        "unknown_sink": owned(_Postgres(), sink="sqlite"),
        "model_version_2": owned(_Postgres(), "--model-version", "2"),
        "timeout_text": owned(_Postgres(), "--lock-timeout-ms", "soon", environ=dsn),
    }
    return results


def _shared(client: Any, **options: Any) -> Any:
    """A new stand-in with ``client``'s stored rows or documents, and ``options``."""
    shared = type(client)(**options)
    if isinstance(client, _Postgres):
        shared.rows = copy.deepcopy(client.rows)
    else:
        shared.documents = copy.deepcopy(client.documents)
    return shared


def _read_only(client: Any) -> dict[str, Any]:
    """Whether the command made a stand-in PostgreSQL connection read-only."""
    return {"read_only": client.read_only} if isinstance(client, _Postgres) else {}


def _malformed_documents(documents: dict[str, Any]) -> None:
    """Give one stored document an ID that is not a SHA-256."""
    first = sorted(documents)[0]
    documents[first] = {**documents[first], "_id": "not-a-sha256"}


def _no_analytics(args: Any) -> Any:
    """Stands in for building a plan without the analytics extra installed."""
    raise ImportError("duckdb")


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own empty directory under ``scratch``."""
    results: dict[str, Any] = {}
    with _fixed(modules), _posix(modules):
        for name, scenario in (
            ("plan", plan_scenarios),
            ("plan_cli", plan_cli_scenarios),
            ("sinks", sinks_scenarios),
            ("reconcile", reconcile_scenarios),
            ("gate", gate_scenarios),
            ("evidence", evidence_scenarios),
            ("archive", archive_scenarios),
            ("status", status_scenarios),
            ("history_cli", history_cli_scenarios),
            ("status_cli", status_cli_scenarios),
            ("publish_cli", publish_cli_scenarios),
        ):
            directory = scratch / name
            directory.mkdir()
            results[name] = scenario(modules, directory)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "archive": {
        "accepted_baseline": {
            "accepted": "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
            "bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "changed_plan": (
                "PublicationEvidenceError: baseline does not establish "
                "acceptance of this publication"
            ),
            "failed": (
                "PublicationEvidenceError: baseline does not establish "
                "acceptance of this publication"
            ),
            "other_plan": (
                "PublicationEvidenceError: baseline does not establish "
                "acceptance of this publication"
            ),
            "other_target": (
                "PublicationEvidenceError: baseline does not establish "
                "acceptance of this publication"
            ),
            "rejected": (
                "PublicationEvidenceError: baseline does not establish "
                "acceptance of this publication"
            ),
            "unknown": "PublicationEvidenceError: accepted baseline was not found",
        },
        "corrupt_archives": {
            "archive_is_file": "PublicationEvidenceError: unsafe publication archive directory",
            "duplicate_attempt": (
                "PublicationEvidenceError: conflicting outcomes for one publication attempt"
            ),
            "invalid_record": (
                "PublicationEvidenceError: cannot read valid publication "
                "evidence <- PublicationEvidenceError: unknown publication "
                "manifest schema"
            ),
            "noncanonical": (
                "PublicationEvidenceError: cannot read valid publication "
                "evidence <- PublicationEvidenceError: noncanonical publication "
                "evidence"
            ),
            "not_a_hash_name": (
                "PublicationEvidenceError: cannot read valid publication "
                "evidence <- PublicationEvidenceError: unsafe publication record path"
            ),
            "not_json": "PublicationEvidenceError: cannot read valid publication evidence",
            "too_large": (
                "PublicationEvidenceError: cannot read valid publication "
                "evidence <- PublicationEvidenceError: publication evidence size "
                "or hash mismatch"
            ),
            "unknown_entry": (
                "PublicationEvidenceError: unknown archive entry or archive limit exceeded"
            ),
            "work_files_ignored": [
                "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
            ],
            "wrong_name": (
                "PublicationEvidenceError: cannot read valid publication "
                "evidence <- PublicationEvidenceError: publication evidence size "
                "or hash mismatch"
            ),
        },
        "empty_history": [],
        "files": {
            "content_addressed": True,
            "names": [
                ".publication.lock",
                "012a497147755f304009f842012d8b154e4c4f49f73b41054fb9ca900ec986d7.json",
                "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf.json",
                "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd.json",
                "67b6f0218103edb8c14d42b58f7a3f69854c230f0bbadc61b3cf8f83be5e9aa5.json",
            ],
        },
        "get_attempt": {
            "bad": "PublicationEvidenceError: attempt ID must be a canonical UUID",
            "rejected": "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf",
            "unknown": None,
        },
        "history": {
            "all": [
                "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
                "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf",
                "012a497147755f304009f842012d8b154e4c4f49f73b41054fb9ca900ec986d7",
                "67b6f0218103edb8c14d42b58f7a3f69854c230f0bbadc61b3cf8f83be5e9aa5",
            ],
            "bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "last_0": "PublicationEvidenceError: history limit must be an integer from 1 to 10000",
            "last_10001": (
                "PublicationEvidenceError: history limit must be an integer from 1 to 10000"
            ),
            "last_2": [
                "012a497147755f304009f842012d8b154e4c4f49f73b41054fb9ca900ec986d7",
                "67b6f0218103edb8c14d42b58f7a3f69854c230f0bbadc61b3cf8f83be5e9aa5",
            ],
            "last_true": (
                "PublicationEvidenceError: history limit must be an integer from 1 to 10000"
            ),
            "target": [
                "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf",
                "67b6f0218103edb8c14d42b58f7a3f69854c230f0bbadc61b3cf8f83be5e9aa5",
            ],
        },
        "matching_history": {
            "bad_selection": "PublicationEvidenceError: unknown publication target",
            "labelled": [
                "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf",
                "67b6f0218103edb8c14d42b58f7a3f69854c230f0bbadc61b3cf8f83be5e9aa5",
            ],
            "other_table": [
                "012a497147755f304009f842012d8b154e4c4f49f73b41054fb9ca900ec986d7",
            ],
            "unlabelled": [
                "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
            ],
        },
        "nothing_created": True,
        "prepare": {
            "bad_attempt": "PublicationEvidenceError: attempt ID must be a canonical UUID",
            "bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "existing": "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
            "existing_with_target": (
                "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf"
            ),
            "other_publication": (
                "PublicationEvidenceError: attempt ID already belongs to a different publication"
            ),
            "other_target": (
                "PublicationEvidenceError: attempt ID already belongs to a different publication"
            ),
        },
        "prepare_new": None,
        "record_refusals": {
            "bad_attempt": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: cannot build consistent "
                "publication evidence <- PublicationEvidenceError: attempt ID "
                "must be a canonical UUID"
            ),
            "bad_target": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: target ID must be 1-64 "
                "lowercase letters, digits, underscores or hyphens, starting "
                "with a letter"
            ),
            "different_outcome": (
                "PublicationEvidenceError: attempt already has a different immutable outcome"
            ),
            "different_times": (
                "PublicationEvidenceError: attempt already has a different immutable outcome"
            ),
            "no_read_back": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: a completed outcome "
                "requires write and read-back evidence"
            ),
            "unknown_failure": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: unknown execution failure code"
            ),
        },
        "recorded": {
            "accepted": "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
            "accepted_again": "5fcb8ddee83623db9da02e2fc5e93a0d352958f5c602a9cbc23fb6357aa2d5dd",
            "failed_document": "012a497147755f304009f842012d8b154e4c4f49f73b41054fb9ca900ec986d7",
            "failed_target": "67b6f0218103edb8c14d42b58f7a3f69854c230f0bbadc61b3cf8f83be5e9aa5",
            "rejected_target": "1de46fd1f67f77d17cbf83322398a692a4bd5080d2336df6434820852b404daf",
        },
    },
    "evidence": {
        "attempt_ids": {
            "'00000000-0000-0000-0000-000000000001'": "00000000-0000-0000-0000-000000000001",
            "'00000000000000000000000000000001'": (
                "PublicationEvidenceError: attempt ID must be a canonical UUID"
            ),
            "'not-a-uuid'": "PublicationEvidenceError: attempt ID must be a canonical UUID",
            "'{00000000-0000-0000-0000-000000000001}'": (
                "PublicationEvidenceError: attempt ID must be a canonical UUID"
            ),
            "None": "PublicationEvidenceError: attempt ID must be a canonical UUID",
        },
        "build_refusals": {
            "bad_attempt": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: attempt ID must be a "
                "canonical UUID"
            ),
            "bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "claimed_rejection": "PublicationEvidenceError: unknown execution failure code",
            "configuration_error": "configuration_error",
            "ended_before_started": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: inconsistent publication "
                "timestamps"
            ),
            "failure_with_evidence": {
                "payload": (
                    'bytes: b\'{"acceptance":null,"counts":{"applied":5,"observed":5,"'
                    'source":5},"created_at":"2026-12-06T12:00:30+00:00","duration_se'
                    'conds":30.0,"ended_at":"2026-12-06T12:00:30+00:00","failure_code'
                    '":"database_error","fingerprints":{"expected_sink_sha256":"483f6'
                    'cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59","ob'
                    'served_sink_sha256":"483f6cae269bcd147726ed5c951303e393b37adcb42'
                    '88eb0b99738ead97dde59","source_artifact_sha256":"bb638a322ec728d'
                    '4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf","source_plan_'
                    'sha256":"009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6'
                    'ccacff919"},"outcome":"failed","output":"postgresql:ons_pay_geog'
                    'raphy_year","pipeline_name":"ons_pay_publication","receipt":{"re'
                    'cords_applied":5,"records_sha256":"009a7587b56ff75b179bf82f06c73'
                    'd665b0655fc4275e9bbc2a3ae6ccacff919","sink":"postgresql","table"'
                    ':"geography_year","vintage":{"model_version":1,"registry_commit"'
                    ':"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256":"e35'
                    'cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"}}'
                    ',"reconciliation":{"changed_field_count":0,"changed_record_count'
                    '":0,"missing_count":0,"passed":true,"unexpected_count":0},"row_c'
                    'ount":5,"run_id":"00000000-0000-0000-0000-000000000001","schema_'
                    'version":1,"sink":"postgresql","source":"sha256:e35cd19acb267c9b'
                    '9d941a567da1742efdf4394b1dde0778bc9fc5523057a879","started_at":"'
                    '2026-12-06T12:00:00+00:00","status":"failed","table":"geography_'
                    'year","vintage":{"model_version":1,"registry_commit":"aaaaaaaaaa'
                    'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256":"e35cd19acb267c9'
                    "b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879\"}}\\n'"
                ),
            },
            "naive_times": (
                "PublicationEvidenceError: cannot build consistent publication "
                "evidence <- PublicationEvidenceError: publication timestamps "
                "must be canonical UTC"
            ),
            "no_read_back": (
                "PublicationEvidenceError: a completed outcome requires write "
                "and read-back evidence"
            ),
            "no_write_receipt": (
                "PublicationEvidenceError: a completed outcome requires write "
                "and read-back evidence"
            ),
            "other_report": (
                "PublicationEvidenceError: reconciliation report contradicts the source plan"
            ),
            "other_report_count": {
                "payload": (
                    'bytes: b\'{"acceptance":{"records_accepted":5,"sink":"postgresql"'
                    ',"sink_snapshot_sha256":"483f6cae269bcd147726ed5c951303e393b37ad'
                    'cb4288eb0b99738ead97dde59","source_plan_sha256":"009a7587b56ff75'
                    'b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919","status":"acc'
                    'epted","table":"geography_year","vintage":{"model_version":1,"re'
                    'gistry_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","sourc'
                    'e_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc'
                    '5523057a879"}},"counts":{"applied":5,"observed":5,"source":5},"c'
                    'reated_at":"2026-12-06T12:00:30+00:00","duration_seconds":30.0,"'
                    'ended_at":"2026-12-06T12:00:30+00:00","failure_code":null,"finge'
                    'rprints":{"expected_sink_sha256":"483f6cae269bcd147726ed5c951303'
                    'e393b37adcb4288eb0b99738ead97dde59","observed_sink_sha256":"483f'
                    '6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59","s'
                    'ource_artifact_sha256":"bb638a322ec728d4e47ff184401f5903228d8a01'
                    'e57d3e13843071dbcbf9f9bf","source_plan_sha256":"009a7587b56ff75b'
                    '179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"},"outcome":"ac'
                    'cepted","output":"postgresql:ons_pay_geography_year","pipeline_n'
                    'ame":"ons_pay_publication","receipt":{"records_applied":5,"recor'
                    'ds_sha256":"009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3'
                    'ae6ccacff919","sink":"postgresql","table":"geography_year","vint'
                    'age":{"model_version":1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaaaaaaaaaa","source_sha256":"e35cd19acb267c9b9d941a567d'
                    'a1742efdf4394b1dde0778bc9fc5523057a879"}},"reconciliation":{"cha'
                    'nged_field_count":0,"changed_record_count":0,"missing_count":0,"'
                    'passed":true,"unexpected_count":0},"row_count":5,"run_id":"00000'
                    '000-0000-0000-0000-000000000001","schema_version":1,"sink":"post'
                    'gresql","source":"sha256:e35cd19acb267c9b9d941a567da1742efdf4394'
                    'b1dde0778bc9fc5523057a879","started_at":"2026-12-06T12:00:00+00:'
                    '00","status":"success","table":"geography_year","vintage":{"mode'
                    'l_version":1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaa","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf43'
                    "94b1dde0778bc9fc5523057a879\"}}\\n'"
                ),
            },
            "unknown_failure": "PublicationEvidenceError: unknown execution failure code",
        },
        "records": {
            "accepted_mongodb_target": {
                "cli_result": {
                    "acceptance": {
                        "records_accepted": 6,
                        "sink": "mongodb",
                        "sink_snapshot_sha256": (
                            "9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee"
                        ),
                        "source_plan_sha256": (
                            "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a"
                        ),
                        "status": "accepted",
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    "counts": {
                        "applied": 6,
                        "observed": 6,
                        "source": 6,
                    },
                    "error": None,
                    "evidence": {
                        "attempt_id": "00000000-0000-0000-0000-000000000066",
                        "record_sha256": (
                            "b94f65195b70cfa31764b0148623fac8613b6746e566d26e02ce54fde05de2ca"
                        ),
                        "replayed": False,
                    },
                    "fingerprints": {
                        "expected_sink_sha256": (
                            "9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee"
                        ),
                        "observed_sink_sha256": (
                            "9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee"
                        ),
                        "source_artifact_sha256": (
                            "4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78"
                        ),
                        "source_plan_sha256": (
                            "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a"
                        ),
                    },
                    "operation": "apply",
                    "reconciliation": {
                        "changed_field_count": 0,
                        "changed_record_count": 0,
                        "missing_count": 0,
                        "passed": True,
                        "unexpected_count": 0,
                    },
                    "schema_version": 1,
                    "sink": "mongodb",
                    "status": "accepted",
                    "table": "local_authority_yoy",
                    "target_id": "example-target",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "exit_code": 0,
                "payload": (
                    '{"acceptance":{"records_accepted":6,"sink":"mongodb","sink_snaps'
                    'hot_sha256":"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb516'
                    '1014827ecbbee","source_plan_sha256":"f27cbadfbbb1f07374e2b17fa5a'
                    'bd5558e65ea6d617334b2f0c9975122ef653a","status":"accepted","tabl'
                    'e":"local_authority_yoy","vintage":{"model_version":1,"registry_'
                    'commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha25'
                    '6":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057'
                    'a879"}},"counts":{"applied":6,"observed":6,"source":6},"created_'
                    'at":"2026-12-06T13:42:00+00:00","duration_seconds":30.0,"ended_a'
                    't":"2026-12-06T13:42:00+00:00","failure_code":null,"fingerprints'
                    '":{"expected_sink_sha256":"9c0aa34ed3b3eda43229366dacbf26770f4e2'
                    'fdce8c5e2cb5161014827ecbbee","observed_sink_sha256":"9c0aa34ed3b'
                    '3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee","source_a'
                    'rtifact_sha256":"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafa'
                    'c13da206ee9522d78","source_plan_sha256":"f27cbadfbbb1f07374e2b17'
                    'fa5abd5558e65ea6d617334b2f0c9975122ef653a"},"outcome":"accepted"'
                    ',"output":"mongodb:ons_pay_local_authority_yoy","pipeline_name":'
                    '"ons_pay_publication","receipt":{"records_applied":6,"records_sh'
                    'a256":"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c997512'
                    '2ef653a","sink":"mongodb","table":"local_authority_yoy","vintage'
                    '":{"model_version":1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaaaaaaa","source_sha256":"e35cd19acb267c9b9d941a567da17'
                    '42efdf4394b1dde0778bc9fc5523057a879"}},"reconciliation":{"change'
                    'd_field_count":0,"changed_record_count":0,"missing_count":0,"pas'
                    'sed":true,"unexpected_count":0},"row_count":6,"run_id":"00000000'
                    '-0000-0000-0000-000000000066","schema_version":2,"sink":"mongodb'
                    '","source":"sha256:e35cd19acb267c9b9d941a567da1742efdf4394b1dde0'
                    '778bc9fc5523057a879","started_at":"2026-12-06T13:41:30+00:00","s'
                    'tatus":"success","table":"local_authority_yoy","target_id":"exam'
                    'ple-target","vintage":{"model_version":1,"registry_commit":"aaaa'
                    'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256":"e35cd19ac'
                    'b267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"}}\n'
                ),
                "record_sha256": (
                    "b94f65195b70cfa31764b0148623fac8613b6746e566d26e02ce54fde05de2ca"
                ),
                "replayed": {
                    "attempt_id": "00000000-0000-0000-0000-000000000066",
                    "record_sha256": (
                        "b94f65195b70cfa31764b0148623fac8613b6746e566d26e02ce54fde05de2ca"
                    ),
                    "replayed": True,
                },
                "to_dict_is_payload": True,
            },
            "accepted_postgresql": {
                "cli_result": {
                    "acceptance": {
                        "records_accepted": 5,
                        "sink": "postgresql",
                        "sink_snapshot_sha256": (
                            "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                        ),
                        "source_plan_sha256": (
                            "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                        ),
                        "status": "accepted",
                        "table": "geography_year",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    "counts": {
                        "applied": 5,
                        "observed": 5,
                        "source": 5,
                    },
                    "error": None,
                    "evidence": {
                        "attempt_id": "00000000-0000-0000-0000-000000000065",
                        "record_sha256": (
                            "38d87750dbb9534bcb776de912b6806fe1f6de2c74c97ff78e8ec4f969d758ed"
                        ),
                        "replayed": False,
                    },
                    "fingerprints": {
                        "expected_sink_sha256": (
                            "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                        ),
                        "observed_sink_sha256": (
                            "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                        ),
                        "source_artifact_sha256": (
                            "bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf"
                        ),
                        "source_plan_sha256": (
                            "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                        ),
                    },
                    "operation": "apply",
                    "reconciliation": {
                        "changed_field_count": 0,
                        "changed_record_count": 0,
                        "missing_count": 0,
                        "passed": True,
                        "unexpected_count": 0,
                    },
                    "schema_version": 1,
                    "sink": "postgresql",
                    "status": "accepted",
                    "table": "geography_year",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "exit_code": 0,
                "payload": (
                    '{"acceptance":{"records_accepted":5,"sink":"postgresql","sink_sn'
                    'apshot_sha256":"483f6cae269bcd147726ed5c951303e393b37adcb4288eb0'
                    'b99738ead97dde59","source_plan_sha256":"009a7587b56ff75b179bf82f'
                    '06c73d665b0655fc4275e9bbc2a3ae6ccacff919","status":"accepted","t'
                    'able":"geography_year","vintage":{"model_version":1,"registry_co'
                    'mmit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256"'
                    ':"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a8'
                    '79"}},"counts":{"applied":5,"observed":5,"source":5},"created_at'
                    '":"2026-12-06T13:41:00+00:00","duration_seconds":30.0,"ended_at"'
                    ':"2026-12-06T13:41:00+00:00","failure_code":null,"fingerprints":'
                    '{"expected_sink_sha256":"483f6cae269bcd147726ed5c951303e393b37ad'
                    'cb4288eb0b99738ead97dde59","observed_sink_sha256":"483f6cae269bc'
                    'd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59","source_art'
                    'ifact_sha256":"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e138'
                    '43071dbcbf9f9bf","source_plan_sha256":"009a7587b56ff75b179bf82f0'
                    '6c73d665b0655fc4275e9bbc2a3ae6ccacff919"},"outcome":"accepted","'
                    'output":"postgresql:ons_pay_geography_year","pipeline_name":"ons'
                    '_pay_publication","receipt":{"records_applied":5,"records_sha256'
                    '":"009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff'
                    '919","sink":"postgresql","table":"geography_year","vintage":{"mo'
                    'del_version":1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaa","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf'
                    '4394b1dde0778bc9fc5523057a879"}},"reconciliation":{"changed_fiel'
                    'd_count":0,"changed_record_count":0,"missing_count":0,"passed":t'
                    'rue,"unexpected_count":0},"row_count":5,"run_id":"00000000-0000-'
                    '0000-0000-000000000065","schema_version":1,"sink":"postgresql","'
                    'source":"sha256:e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778'
                    'bc9fc5523057a879","started_at":"2026-12-06T13:40:30+00:00","stat'
                    'us":"success","table":"geography_year","vintage":{"model_version'
                    '":1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"'
                    ',"source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde07'
                    '78bc9fc5523057a879"}}\n'
                ),
                "record_sha256": (
                    "38d87750dbb9534bcb776de912b6806fe1f6de2c74c97ff78e8ec4f969d758ed"
                ),
                "replayed": {
                    "attempt_id": "00000000-0000-0000-0000-000000000065",
                    "record_sha256": (
                        "38d87750dbb9534bcb776de912b6806fe1f6de2c74c97ff78e8ec4f969d758ed"
                    ),
                    "replayed": True,
                },
                "to_dict_is_payload": True,
            },
            "failed_mongodb": {
                "cli_result": {
                    "acceptance": None,
                    "counts": {
                        "applied": None,
                        "observed": None,
                        "source": 6,
                    },
                    "error": {
                        "code": "database_error",
                        "message": "Recorded publication attempt did not succeed.",
                    },
                    "evidence": {
                        "attempt_id": "00000000-0000-0000-0000-000000000068",
                        "record_sha256": (
                            "93d80aac195b8b2a8f238f051e34c566d4be50055f2b055fed9e97a2640985ab"
                        ),
                        "replayed": False,
                    },
                    "fingerprints": {
                        "expected_sink_sha256": (
                            "9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee"
                        ),
                        "observed_sink_sha256": None,
                        "source_artifact_sha256": (
                            "4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78"
                        ),
                        "source_plan_sha256": (
                            "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a"
                        ),
                    },
                    "operation": "apply",
                    "reconciliation": None,
                    "schema_version": 1,
                    "sink": "mongodb",
                    "status": "failed",
                    "table": "local_authority_yoy",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "exit_code": 4,
                "payload": (
                    '{"acceptance":null,"counts":{"applied":null,"observed":null,"sou'
                    'rce":6},"created_at":"2026-12-06T13:44:00+00:00","duration_secon'
                    'ds":30.0,"ended_at":"2026-12-06T13:44:00+00:00","failure_code":"'
                    'database_error","fingerprints":{"expected_sink_sha256":"9c0aa34e'
                    'd3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee","obser'
                    'ved_sink_sha256":null,"source_artifact_sha256":"4563373a2cf4b1ca'
                    '136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78","source_plan_s'
                    'ha256":"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c99751'
                    '22ef653a"},"outcome":"failed","output":"mongodb:ons_pay_local_au'
                    'thority_yoy","pipeline_name":"ons_pay_publication","receipt":nul'
                    'l,"reconciliation":null,"row_count":0,"run_id":"00000000-0000-00'
                    '00-0000-000000000068","schema_version":1,"sink":"mongodb","sourc'
                    'e":"sha256:e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc'
                    '5523057a879","started_at":"2026-12-06T13:43:30+00:00","status":"'
                    'failed","table":"local_authority_yoy","vintage":{"model_version"'
                    ':1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
                    '"source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde077'
                    '8bc9fc5523057a879"}}\n'
                ),
                "record_sha256": (
                    "93d80aac195b8b2a8f238f051e34c566d4be50055f2b055fed9e97a2640985ab"
                ),
                "replayed": {
                    "attempt_id": "00000000-0000-0000-0000-000000000068",
                    "record_sha256": (
                        "93d80aac195b8b2a8f238f051e34c566d4be50055f2b055fed9e97a2640985ab"
                    ),
                    "replayed": True,
                },
                "to_dict_is_payload": True,
            },
            "rejected_mongodb_target": {
                "cli_result": {
                    "acceptance": None,
                    "counts": {
                        "applied": 6,
                        "observed": 6,
                        "source": 6,
                    },
                    "error": {
                        "code": "acceptance_rejected",
                        "message": "Recorded publication attempt did not succeed.",
                    },
                    "evidence": {
                        "attempt_id": "00000000-0000-0000-0000-000000000069",
                        "record_sha256": (
                            "72bcbb9e8795cc4d612d4bade3762330a41d17fb8bc3d57f8c3760c230cc4778"
                        ),
                        "replayed": False,
                    },
                    "fingerprints": {
                        "expected_sink_sha256": (
                            "9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee"
                        ),
                        "observed_sink_sha256": (
                            "cd40f2f2b6c817271fb1781ce4eb3e507792a632e8c70710387f327f55f4a66b"
                        ),
                        "source_artifact_sha256": (
                            "4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78"
                        ),
                        "source_plan_sha256": (
                            "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a"
                        ),
                    },
                    "operation": "apply",
                    "reconciliation": {
                        "changed_field_count": 2,
                        "changed_record_count": 1,
                        "missing_count": 1,
                        "passed": False,
                        "unexpected_count": 1,
                    },
                    "schema_version": 1,
                    "sink": "mongodb",
                    "status": "rejected",
                    "table": "local_authority_yoy",
                    "target_id": "example-target",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "exit_code": 3,
                "payload": (
                    '{"acceptance":null,"counts":{"applied":6,"observed":6,"source":6'
                    '},"created_at":"2026-12-06T13:45:00+00:00","duration_seconds":30'
                    '.0,"ended_at":"2026-12-06T13:45:00+00:00","failure_code":"accept'
                    'ance_rejected","fingerprints":{"expected_sink_sha256":"9c0aa34ed'
                    '3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee","observ'
                    'ed_sink_sha256":"cd40f2f2b6c817271fb1781ce4eb3e507792a632e8c7071'
                    '0387f327f55f4a66b","source_artifact_sha256":"4563373a2cf4b1ca136'
                    'c4ac505ece1e94f780d29ba0fafac13da206ee9522d78","source_plan_sha2'
                    '56":"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122e'
                    'f653a"},"outcome":"rejected","output":"mongodb:ons_pay_local_aut'
                    'hority_yoy","pipeline_name":"ons_pay_publication","receipt":{"re'
                    'cords_applied":6,"records_sha256":"f27cbadfbbb1f07374e2b17fa5abd'
                    '5558e65ea6d617334b2f0c9975122ef653a","sink":"mongodb","table":"l'
                    'ocal_authority_yoy","vintage":{"model_version":1,"registry_commi'
                    't":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256":"e'
                    '35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"'
                    '}},"reconciliation":{"changed_field_count":2,"changed_record_cou'
                    'nt":1,"missing_count":1,"passed":false,"unexpected_count":1},"ro'
                    'w_count":6,"run_id":"00000000-0000-0000-0000-000000000069","sche'
                    'ma_version":2,"sink":"mongodb","source":"sha256:e35cd19acb267c9b'
                    '9d941a567da1742efdf4394b1dde0778bc9fc5523057a879","started_at":"'
                    '2026-12-06T13:44:30+00:00","status":"failed","table":"local_auth'
                    'ority_yoy","target_id":"example-target","vintage":{"model_versio'
                    'n":1,"registry_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    '","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0'
                    '778bc9fc5523057a879"}}\n'
                ),
                "record_sha256": (
                    "72bcbb9e8795cc4d612d4bade3762330a41d17fb8bc3d57f8c3760c230cc4778"
                ),
                "replayed": {
                    "attempt_id": "00000000-0000-0000-0000-000000000069",
                    "record_sha256": (
                        "72bcbb9e8795cc4d612d4bade3762330a41d17fb8bc3d57f8c3760c230cc4778"
                    ),
                    "replayed": True,
                },
                "to_dict_is_payload": True,
            },
            "rejected_postgresql": {
                "cli_result": {
                    "acceptance": None,
                    "counts": {
                        "applied": 5,
                        "observed": 5,
                        "source": 5,
                    },
                    "error": {
                        "code": "acceptance_rejected",
                        "message": "Recorded publication attempt did not succeed.",
                    },
                    "evidence": {
                        "attempt_id": "00000000-0000-0000-0000-000000000067",
                        "record_sha256": (
                            "5060e5076202cd30f86e692bb9a554a111b256cef35d5d10f1a5f9c5882eb4cb"
                        ),
                        "replayed": False,
                    },
                    "fingerprints": {
                        "expected_sink_sha256": (
                            "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                        ),
                        "observed_sink_sha256": (
                            "8d03513e1041a0cf5004a0f8e5812ec74ed0912d7d7e2dd8a6e91954af93fdc2"
                        ),
                        "source_artifact_sha256": (
                            "bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf"
                        ),
                        "source_plan_sha256": (
                            "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                        ),
                    },
                    "operation": "apply",
                    "reconciliation": {
                        "changed_field_count": 1,
                        "changed_record_count": 1,
                        "missing_count": 1,
                        "passed": False,
                        "unexpected_count": 1,
                    },
                    "schema_version": 1,
                    "sink": "postgresql",
                    "status": "rejected",
                    "table": "geography_year",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
                "exit_code": 3,
                "payload": (
                    '{"acceptance":null,"counts":{"applied":5,"observed":5,"source":5'
                    '},"created_at":"2026-12-06T13:43:00+00:00","duration_seconds":30'
                    '.0,"ended_at":"2026-12-06T13:43:00+00:00","failure_code":"accept'
                    'ance_rejected","fingerprints":{"expected_sink_sha256":"483f6cae2'
                    '69bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59","observ'
                    'ed_sink_sha256":"8d03513e1041a0cf5004a0f8e5812ec74ed0912d7d7e2dd'
                    '8a6e91954af93fdc2","source_artifact_sha256":"bb638a322ec728d4e47'
                    'ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf","source_plan_sha2'
                    '56":"009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccac'
                    'ff919"},"outcome":"rejected","output":"postgresql:ons_pay_geogra'
                    'phy_year","pipeline_name":"ons_pay_publication","receipt":{"reco'
                    'rds_applied":5,"records_sha256":"009a7587b56ff75b179bf82f06c73d6'
                    '65b0655fc4275e9bbc2a3ae6ccacff919","sink":"postgresql","table":"'
                    'geography_year","vintage":{"model_version":1,"registry_commit":"'
                    'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256":"e35cd'
                    '19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"}},"'
                    'reconciliation":{"changed_field_count":1,"changed_record_count":'
                    '1,"missing_count":1,"passed":false,"unexpected_count":1},"row_co'
                    'unt":5,"run_id":"00000000-0000-0000-0000-000000000067","schema_v'
                    'ersion":1,"sink":"postgresql","source":"sha256:e35cd19acb267c9b9'
                    'd941a567da1742efdf4394b1dde0778bc9fc5523057a879","started_at":"2'
                    '026-12-06T13:42:30+00:00","status":"failed","table":"geography_y'
                    'ear","vintage":{"model_version":1,"registry_commit":"aaaaaaaaaaa'
                    'aaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_sha256":"e35cd19acb267c9b'
                    '9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"}}\n'
                ),
                "record_sha256": (
                    "5060e5076202cd30f86e692bb9a554a111b256cef35d5d10f1a5f9c5882eb4cb"
                ),
                "replayed": {
                    "attempt_id": "00000000-0000-0000-0000-000000000067",
                    "record_sha256": (
                        "5060e5076202cd30f86e692bb9a554a111b256cef35d5d10f1a5f9c5882eb4cb"
                    ),
                    "replayed": True,
                },
                "to_dict_is_payload": True,
            },
        },
        "selections": {
            "bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "model_version_true": "PublicationEvidenceError: invalid publication vintage",
            "short_commit": "PublicationEvidenceError: invalid publication vintage",
            "unknown_sink": "PublicationEvidenceError: unknown publication target",
            "unknown_table": "PublicationEvidenceError: unknown publication target",
            "upper_case_sha256": (
                "PublicationEvidenceError: invalid publication evidence fingerprint"
            ),
            "valid": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
            },
            "vintage_fields": "PublicationEvidenceError: invalid publication evidence fields",
            "with_target": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
            },
        },
        "target_ids": {
            "''": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "'1a'": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "'Example'": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "'a b'": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "'a'": "a",
            "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'": (
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            ),
            "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "'example_target-1'": "example_target-1",
            "1": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
        },
        "validation_refusals": {
            "acceptance_count": (
                "PublicationEvidenceError: accepted publication lacks matching gate evidence"
            ),
            "acceptance_fields": "PublicationEvidenceError: invalid publication evidence fields",
            "acceptance_status": (
                "PublicationEvidenceError: accepted publication lacks matching gate evidence"
            ),
            "accepted_failure_code": (
                "PublicationEvidenceError: accepted publication lacks matching gate evidence"
            ),
            "applied_count": "PublicationEvidenceError: applied count contradicts write receipt",
            "bad_attempt": "PublicationEvidenceError: attempt ID must be a canonical UUID",
            "bad_target": (
                "PublicationEvidenceError: target ID must be 1-64 lowercase "
                "letters, digits, underscores or hyphens, starting with a letter"
            ),
            "changed_counts": "PublicationEvidenceError: reconciliation counts are inconsistent",
            "changed_field_count": (
                "PublicationEvidenceError: reconciliation counts are inconsistent"
            ),
            "count_fields": "PublicationEvidenceError: invalid publication evidence fields",
            "created_at": "PublicationEvidenceError: inconsistent publication timestamps",
            "ended_before_started": (
                "PublicationEvidenceError: inconsistent publication timestamps"
            ),
            "extra_field": "PublicationEvidenceError: invalid publication evidence fields",
            "failed_claimed_rejection": (
                "PublicationEvidenceError: failed publication cannot claim a "
                "completed gate rejection"
            ),
            "failed_observed": (
                "PublicationEvidenceError: observed values lack a reconciliation report"
            ),
            "failed_unknown_code": (
                "PublicationEvidenceError: unsuccessful publication has invalid failure evidence"
            ),
            "failed_without_code": (
                "PublicationEvidenceError: unsuccessful publication has invalid failure evidence"
            ),
            "fingerprint_fields": "PublicationEvidenceError: invalid publication evidence fields",
            "integer_duration": "PublicationEvidenceError: inconsistent publication timestamps",
            "large_source_count": "PublicationEvidenceError: invalid publication evidence count",
            "manifest_status": (
                "PublicationEvidenceError: manifest status contradicts publication outcome"
            ),
            "missing_count": "PublicationEvidenceError: reconciliation counts are inconsistent",
            "missing_field": "PublicationEvidenceError: invalid publication evidence fields",
            "naive_started_at": (
                "PublicationEvidenceError: publication timestamps must be canonical UTC"
            ),
            "negative_source_count": (
                "PublicationEvidenceError: invalid publication evidence count"
            ),
            "no_reconciliation": (
                "PublicationEvidenceError: observed values lack a reconciliation report"
            ),
            "no_target_in_schema_2": (
                "PublicationEvidenceError: invalid publication evidence fields"
            ),
            "not_an_object": "PublicationEvidenceError: unknown publication manifest schema",
            "observed_count_type": "PublicationEvidenceError: invalid publication evidence count",
            "observed_fingerprint": (
                "PublicationEvidenceError: invalid publication evidence fingerprint"
            ),
            "offset_started_at": (
                "PublicationEvidenceError: publication timestamps must be canonical UTC"
            ),
            "other_pipeline": "PublicationEvidenceError: unknown publication manifest schema",
            "output": (
                "PublicationEvidenceError: manifest source or output contradicts publication"
            ),
            "passed_one": "PublicationEvidenceError: reconciliation verdict contradicts evidence",
            "plan_fingerprint": (
                "PublicationEvidenceError: invalid publication evidence fingerprint"
            ),
            "receipt_count": "PublicationEvidenceError: publication receipt contradicts source",
            "receipt_fields": "PublicationEvidenceError: invalid publication evidence fields",
            "receipt_fingerprint": (
                "PublicationEvidenceError: publication receipt contradicts source"
            ),
            "receipt_sink": "PublicationEvidenceError: publication receipt contradicts source",
            "reconciliation_fields": (
                "PublicationEvidenceError: invalid publication evidence fields"
            ),
            "rejected_acceptance": (
                "PublicationEvidenceError: unsuccessful publication has invalid failure evidence"
            ),
            "rejected_failure_code": (
                "PublicationEvidenceError: rejected publication lacks a completed gate rejection"
            ),
            "rejected_without_receipt": (
                "PublicationEvidenceError: applied count contradicts write receipt"
            ),
            "row_count": "PublicationEvidenceError: manifest count contradicts write receipt",
            "schema_version_3": "PublicationEvidenceError: unknown publication manifest schema",
            "schema_version_text": "PublicationEvidenceError: unknown publication manifest schema",
            "schema_version_true": "PublicationEvidenceError: unknown publication manifest schema",
            "source": (
                "PublicationEvidenceError: manifest source or output contradicts publication"
            ),
            "target_in_schema_1": "PublicationEvidenceError: invalid publication evidence fields",
            "unknown_outcome": "PublicationEvidenceError: unknown publication outcome",
            "unknown_sink": "PublicationEvidenceError: unknown publication target",
            "verdict": "PublicationEvidenceError: reconciliation verdict contradicts evidence",
            "vintage_model": "PublicationEvidenceError: invalid publication vintage",
            "vintage_sha256": "PublicationEvidenceError: invalid publication evidence fingerprint",
            "wrong_duration": "PublicationEvidenceError: inconsistent publication timestamps",
            "z_started_at": (
                "PublicationEvidenceError: publication timestamps must be canonical UTC"
            ),
        },
    },
    "gate": {
        "mongodb": {
            "records_accepted": 5,
            "sink": "mongodb",
            "sink_snapshot_sha256": (
                "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
            ),
            "source_plan_sha256": (
                "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
            ),
            "status": "accepted",
            "table": "geography_year",
            "vintage": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
        },
        "postgresql": {
            "records_accepted": 6,
            "sink": "postgresql",
            "sink_snapshot_sha256": (
                "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
            ),
            "source_plan_sha256": (
                "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
            ),
            "status": "accepted",
            "table": "local_authority_yoy",
            "vintage": {
                "model_version": 1,
                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "source_sha256": (
                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                ),
            },
        },
        "publish_and_accept_mongodb": {
            "acceptance": {
                "records_accepted": 5,
                "sink": "mongodb",
                "sink_snapshot_sha256": (
                    "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
                ),
                "source_plan_sha256": (
                    "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
                ),
                "status": "accepted",
                "table": "geography_year",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "calls": [
                [
                    "replace_one",
                    {
                        "_id": "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c",
                    },
                    "sha256:2fd914fa334f9b8e47251fce47c9f6885f33be22f9c41f833b5dd7278c93210b",
                    True,
                ],
                [
                    "replace_one",
                    {
                        "_id": "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1",
                    },
                    "sha256:126b28ca239e8073d5dbc5055db675ae5723b29fb53b491165e15fcf8f7c410f",
                    True,
                ],
                [
                    "replace_one",
                    {
                        "_id": "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7",
                    },
                    "sha256:1fb649e6ee65bd60b50c1d245b38a2d8b692f8ca518485944fc6cb3e33970d87",
                    True,
                ],
                [
                    "replace_one",
                    {
                        "_id": "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e",
                    },
                    "sha256:fc440f3025564af2b9e5d68bdf7b6869022800e60a5b7db0580586dfc7af7849",
                    True,
                ],
                [
                    "replace_one",
                    {
                        "_id": "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836",
                    },
                    "sha256:4734e255f6ac773644175e94487637d7d0a5f0b514edb175acb1a1f6e659ebfc",
                    True,
                ],
                [
                    "find",
                    "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                ],
                [
                    "limit",
                    100001,
                ],
            ],
        },
        "publish_and_accept_mongodb_drifted": (
            "PublicationAcceptanceError: sink read-back does not match the complete source"
        ),
        "publish_and_accept_postgres": {
            "acceptance": {
                "records_accepted": 6,
                "sink": "postgresql",
                "sink_snapshot_sha256": (
                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                ),
                "source_plan_sha256": (
                    "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                ),
                "status": "accepted",
                "table": "local_authority_yoy",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "calls": [
                [
                    "execute",
                    "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                ],
                [
                    "cursor",
                ],
                [
                    "executemany",
                    "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                    "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                ],
                [
                    "cursor.close",
                ],
                [
                    "commit",
                ],
                [
                    "select",
                    "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                    "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                ],
                [
                    "fetchall",
                    6,
                ],
            ],
        },
        "publish_and_accept_postgres_drifted": (
            "PublicationAcceptanceError: sink read-back does not match the complete source"
        ),
        "refusals": {
            "agreeing_wrong_hashes": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "changed_fields": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "drifted": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "invalid_plan": (
                "PublicationAcceptanceError: source plan cannot be accepted <- "
                "PublishPlanError: publishing plan record fingerprint does not match"
            ),
            "missing_ids": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "mixed_sinks": (
                "PublicationAcceptanceError: source plan cannot be accepted <- "
                "PublishPlanError: sink requires a document publishing plan"
            ),
            "not_passed": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "observed_hash": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "passed_one": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "receipt_count": (
                "PublicationAcceptanceError: publication receipt does not match the source plan"
            ),
            "receipt_count_type": (
                "PublicationAcceptanceError: publication receipt does not match the source plan"
            ),
            "receipt_fingerprint": (
                "PublicationAcceptanceError: publication receipt does not match the source plan"
            ),
            "receipt_table": (
                "PublicationAcceptanceError: publication receipt does not match the source plan"
            ),
            "receipt_vintage": (
                "PublicationAcceptanceError: publication receipt does not match the source plan"
            ),
            "report_count_type": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "report_expected_count": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "report_observed_count": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "report_plan": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "report_sink": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "report_table": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "report_vintage": (
                "PublicationAcceptanceError: read-back report does not match the publication"
            ),
            "unexpected_ids": (
                "PublicationAcceptanceError: sink read-back does not match the complete source"
            ),
            "unknown_sink": "PublicationAcceptanceError: unsupported publication sink",
        },
    },
    "history_cli": {
        "abbreviated_flag": {
            "status": 2,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                "missing arguments; use data-platform-lab "
                'ons-pay-publication-history --help."}}\n'
            ),
        },
        "all": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "history",\n'
                '  "records": [\n'
                "    {\n"
                '      "record_sha256": '
                '"15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02",\n'
                '      "manifest": {\n'
                '        "acceptance": {\n'
                '          "records_accepted": 6,\n'
                '          "sink": "postgresql",\n'
                '          "sink_snapshot_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                '          "source_plan_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                '          "status": "accepted",\n'
                '          "table": "local_authority_yoy",\n'
                '          "vintage": {\n'
                '            "model_version": 1,\n'
                '            "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '            "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "          }\n"
                "        },\n"
                '        "counts": {\n'
                '          "applied": 6,\n'
                '          "observed": 6,\n'
                '          "source": 6\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:01:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:01:00+00:00",\n'
                '        "failure_code": null,\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                '          "observed_sink_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                '          "source_artifact_sha256": '
                '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                '          "source_plan_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"\n'
                "        },\n"
                '        "outcome": "accepted",\n'
                '        "output": "postgresql:ons_pay_local_authority_yoy",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": {\n'
                '          "records_applied": 6,\n'
                '          "records_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                '          "sink": "postgresql",\n'
                '          "table": "local_authority_yoy",\n'
                '          "vintage": {\n'
                '            "model_version": 1,\n'
                '            "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '            "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "          }\n"
                "        },\n"
                '        "reconciliation": {\n'
                '          "changed_field_count": 0,\n'
                '          "changed_record_count": 0,\n'
                '          "missing_count": 0,\n'
                '          "passed": true,\n'
                '          "unexpected_count": 0\n'
                "        },\n"
                '        "row_count": 6,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000001",\n'
                '        "schema_version": 1,\n'
                '        "sink": "postgresql",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:00:30+00:00",\n'
                '        "status": "success",\n'
                '        "table": "local_authority_yoy",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    },\n"
                "    {\n"
                '      "record_sha256": '
                '"83066e20a320d8bded7cbbf3aad90fc4b901a11b94247c9d860a9a232c7264bd",\n'
                '      "manifest": {\n'
                '        "acceptance": null,\n'
                '        "counts": {\n'
                '          "applied": 6,\n'
                '          "observed": 6,\n'
                '          "source": 6\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:02:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:02:00+00:00",\n'
                '        "failure_code": "acceptance_rejected",\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                '          "observed_sink_sha256": '
                '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476",\n'
                '          "source_artifact_sha256": '
                '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                '          "source_plan_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"\n'
                "        },\n"
                '        "outcome": "rejected",\n'
                '        "output": "postgresql:ons_pay_local_authority_yoy",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": {\n'
                '          "records_applied": 6,\n'
                '          "records_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                '          "sink": "postgresql",\n'
                '          "table": "local_authority_yoy",\n'
                '          "vintage": {\n'
                '            "model_version": 1,\n'
                '            "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '            "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "          }\n"
                "        },\n"
                '        "reconciliation": {\n'
                '          "changed_field_count": 1,\n'
                '          "changed_record_count": 1,\n'
                '          "missing_count": 1,\n'
                '          "passed": false,\n'
                '          "unexpected_count": 1\n'
                "        },\n"
                '        "row_count": 6,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000002",\n'
                '        "schema_version": 2,\n'
                '        "sink": "postgresql",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:01:30+00:00",\n'
                '        "status": "failed",\n'
                '        "table": "local_authority_yoy",\n'
                '        "target_id": "example-target",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    },\n"
                "    {\n"
                '      "record_sha256": '
                '"fb8460e50d213c5a6effb0edd16dbe54cca27b2959d565135c13b9a96292ca92",\n'
                '      "manifest": {\n'
                '        "acceptance": null,\n'
                '        "counts": {\n'
                '          "applied": null,\n'
                '          "observed": null,\n'
                '          "source": 5\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:03:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:03:00+00:00",\n'
                '        "failure_code": "database_error",\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                '          "observed_sink_sha256": null,\n'
                '          "source_artifact_sha256": '
                '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                '          "source_plan_sha256": '
                '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"\n'
                "        },\n"
                '        "outcome": "failed",\n'
                '        "output": "mongodb:ons_pay_geography_year",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": null,\n'
                '        "reconciliation": null,\n'
                '        "row_count": 0,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000003",\n'
                '        "schema_version": 2,\n'
                '        "sink": "mongodb",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:02:30+00:00",\n'
                '        "status": "failed",\n'
                '        "table": "geography_year",\n'
                '        "target_id": "example-target",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "attempt": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "history",\n'
                '  "records": [\n'
                "    {\n"
                '      "record_sha256": '
                '"83066e20a320d8bded7cbbf3aad90fc4b901a11b94247c9d860a9a232c7264bd",\n'
                '      "manifest": {\n'
                '        "acceptance": null,\n'
                '        "counts": {\n'
                '          "applied": 6,\n'
                '          "observed": 6,\n'
                '          "source": 6\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:02:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:02:00+00:00",\n'
                '        "failure_code": "acceptance_rejected",\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                '          "observed_sink_sha256": '
                '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476",\n'
                '          "source_artifact_sha256": '
                '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                '          "source_plan_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"\n'
                "        },\n"
                '        "outcome": "rejected",\n'
                '        "output": "postgresql:ons_pay_local_authority_yoy",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": {\n'
                '          "records_applied": 6,\n'
                '          "records_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                '          "sink": "postgresql",\n'
                '          "table": "local_authority_yoy",\n'
                '          "vintage": {\n'
                '            "model_version": 1,\n'
                '            "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '            "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "          }\n"
                "        },\n"
                '        "reconciliation": {\n'
                '          "changed_field_count": 1,\n'
                '          "changed_record_count": 1,\n'
                '          "missing_count": 1,\n'
                '          "passed": false,\n'
                '          "unexpected_count": 1\n'
                "        },\n"
                '        "row_count": 6,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000002",\n'
                '        "schema_version": 2,\n'
                '        "sink": "postgresql",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:01:30+00:00",\n'
                '        "status": "failed",\n'
                '        "table": "local_authority_yoy",\n'
                '        "target_id": "example-target",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "attempt_and_target": {
            "status": 0,
            "stderr": "",
            "stdout": (
                '{\n  "schema_version": 1,\n  "operation": "history",\n  "records": []\n}\n'
            ),
        },
        "bad_attempt": {
            "status": 5,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "evidence_error", "message": "Cannot inspect '
                'valid publication evidence."}}\n'
            ),
        },
        "bad_target": {
            "status": 2,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "invalid_arguments", "message": "target ID '
                "must be 1-64 lowercase letters, digits, underscores or hyphens, "
                'starting with a letter"}}\n'
            ),
        },
        "corrupt_archive": {
            "status": 5,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "evidence_error", "message": "Cannot inspect '
                'valid publication evidence."}}\n'
            ),
        },
        "last_0": {
            "status": 5,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "evidence_error", "message": "Cannot inspect '
                'valid publication evidence."}}\n'
            ),
        },
        "last_1": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "history",\n'
                '  "records": [\n'
                "    {\n"
                '      "record_sha256": '
                '"fb8460e50d213c5a6effb0edd16dbe54cca27b2959d565135c13b9a96292ca92",\n'
                '      "manifest": {\n'
                '        "acceptance": null,\n'
                '        "counts": {\n'
                '          "applied": null,\n'
                '          "observed": null,\n'
                '          "source": 5\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:03:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:03:00+00:00",\n'
                '        "failure_code": "database_error",\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                '          "observed_sink_sha256": null,\n'
                '          "source_artifact_sha256": '
                '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                '          "source_plan_sha256": '
                '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"\n'
                "        },\n"
                '        "outcome": "failed",\n'
                '        "output": "mongodb:ons_pay_geography_year",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": null,\n'
                '        "reconciliation": null,\n'
                '        "row_count": 0,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000003",\n'
                '        "schema_version": 2,\n'
                '        "sink": "mongodb",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:02:30+00:00",\n'
                '        "status": "failed",\n'
                '        "table": "geography_year",\n'
                '        "target_id": "example-target",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "last_text": {
            "status": 2,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                "missing arguments; use data-platform-lab "
                'ons-pay-publication-history --help."}}\n'
            ),
        },
        "missing_archive": {
            "status": 0,
            "stderr": "",
            "stdout": (
                '{\n  "schema_version": 1,\n  "operation": "history",\n  "records": []\n}\n'
            ),
        },
        "target": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "history",\n'
                '  "records": [\n'
                "    {\n"
                '      "record_sha256": '
                '"83066e20a320d8bded7cbbf3aad90fc4b901a11b94247c9d860a9a232c7264bd",\n'
                '      "manifest": {\n'
                '        "acceptance": null,\n'
                '        "counts": {\n'
                '          "applied": 6,\n'
                '          "observed": 6,\n'
                '          "source": 6\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:02:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:02:00+00:00",\n'
                '        "failure_code": "acceptance_rejected",\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                '          "observed_sink_sha256": '
                '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476",\n'
                '          "source_artifact_sha256": '
                '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                '          "source_plan_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"\n'
                "        },\n"
                '        "outcome": "rejected",\n'
                '        "output": "postgresql:ons_pay_local_authority_yoy",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": {\n'
                '          "records_applied": 6,\n'
                '          "records_sha256": '
                '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                '          "sink": "postgresql",\n'
                '          "table": "local_authority_yoy",\n'
                '          "vintage": {\n'
                '            "model_version": 1,\n'
                '            "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '            "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "          }\n"
                "        },\n"
                '        "reconciliation": {\n'
                '          "changed_field_count": 1,\n'
                '          "changed_record_count": 1,\n'
                '          "missing_count": 1,\n'
                '          "passed": false,\n'
                '          "unexpected_count": 1\n'
                "        },\n"
                '        "row_count": 6,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000002",\n'
                '        "schema_version": 2,\n'
                '        "sink": "postgresql",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:01:30+00:00",\n'
                '        "status": "failed",\n'
                '        "table": "local_authority_yoy",\n'
                '        "target_id": "example-target",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    },\n"
                "    {\n"
                '      "record_sha256": '
                '"fb8460e50d213c5a6effb0edd16dbe54cca27b2959d565135c13b9a96292ca92",\n'
                '      "manifest": {\n'
                '        "acceptance": null,\n'
                '        "counts": {\n'
                '          "applied": null,\n'
                '          "observed": null,\n'
                '          "source": 5\n'
                "        },\n"
                '        "created_at": "2026-12-06T12:03:00+00:00",\n'
                '        "duration_seconds": 30.0,\n'
                '        "ended_at": "2026-12-06T12:03:00+00:00",\n'
                '        "failure_code": "database_error",\n'
                '        "fingerprints": {\n'
                '          "expected_sink_sha256": '
                '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                '          "observed_sink_sha256": null,\n'
                '          "source_artifact_sha256": '
                '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                '          "source_plan_sha256": '
                '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"\n'
                "        },\n"
                '        "outcome": "failed",\n'
                '        "output": "mongodb:ons_pay_geography_year",\n'
                '        "pipeline_name": "ons_pay_publication",\n'
                '        "receipt": null,\n'
                '        "reconciliation": null,\n'
                '        "row_count": 0,\n'
                '        "run_id": "00000000-0000-0000-0000-000000000003",\n'
                '        "schema_version": 2,\n'
                '        "sink": "mongodb",\n'
                '        "source": "sha256:e35cd19acb267c9b9d941a567da1742efdf439'
                '4b1dde0778bc9fc5523057a879",\n'
                '        "started_at": "2026-12-06T12:02:30+00:00",\n'
                '        "status": "failed",\n'
                '        "table": "geography_year",\n'
                '        "target_id": "example-target",\n'
                '        "vintage": {\n'
                '          "model_version": 1,\n'
                '          "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '          "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "        }\n"
                "      }\n"
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "unknown_attempt": {
            "status": 0,
            "stderr": "",
            "stdout": (
                '{\n  "schema_version": 1,\n  "operation": "history",\n  "records": []\n}\n'
            ),
        },
        "unknown_flag": {
            "status": 2,
            "stderr": "",
            "stdout": (
                '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                "missing arguments; use data-platform-lab "
                'ons-pay-publication-history --help."}}\n'
            ),
        },
    },
    "plan": {
        "changed_gold_file": "CatalogError: curated Parquet no longer matches its receipt SHA-256",
        "identity": {
            "canonical_json": '{"a":"£","b":[1,2.5,null],"c":{"z":true}}',
            "record_id": "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d",
        },
        "max_rows_6": "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",
        "plans": {
            "geography_year document": {
                "dataset_id": "ons-gross-median-weekly-pay",
                "records": [
                    {
                        "_id": "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "geography_year",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "geography_year",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "geography_year",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "geography_year",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "geography_year",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                ],
                "records_sha256": (
                    "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
                ),
                "schema_version": 1,
                "shape": "document",
                "source_artifact_sha256": (
                    "bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf"
                ),
                "source_rows": 5,
                "table": "geography_year",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "geography_year relational": {
                "dataset_id": "ons-gross-median-weekly-pay",
                "records": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 2,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 200.0,
                        "median_area_weekly_pay_gbp": 150.0,
                        "min_area_weekly_pay_gbp": 100.0,
                        "model_version": 1,
                        "pay_year": 2022,
                        "record_id": (
                            "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2023,
                        "record_id": (
                            "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2024,
                        "record_id": (
                            "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2025,
                        "record_id": (
                            "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2023,
                        "record_id": (
                            "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836"
                        ),
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                ],
                "records_sha256": (
                    "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                ),
                "schema_version": 1,
                "shape": "relational",
                "source_artifact_sha256": (
                    "bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf"
                ),
                "source_rows": 5,
                "table": "geography_year",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "local_authority_yoy document": {
                "dataset_id": "ons-gross-median-weekly-pay",
                "records": [
                    {
                        "_id": "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad933ddf1d55aa5521",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "f7b7aacf9d8f5504390d78246447b0d45d9a88d759b514078be0d3a323097c5b",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "f054f2a44c23d7375d0f810635e759ce5f7f2b3b23ce01ad3d02a000f0e72fa0",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "811374e0f99af39e4285b3879100a8ffa7dceb36e83da8ab8b3d442cfcea59b6",
                        "data": {
                            "area_code": "B001",
                            "area_name": "Area B",
                            "pay_year": 2022,
                            "previous_weekly_pay_gbp": None,
                            "previous_year": None,
                            "reference_date": "2022-04-01",
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                            "status_code": None,
                            "weekly_pay_gbp": 200.0,
                            "yoy_nominal_pct": None,
                        },
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                    {
                        "_id": "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f2264c590381568",
                        "data": {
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
                        "dataset_id": "ons-gross-median-weekly-pay",
                        "schema_version": 1,
                        "table": "local_authority_yoy",
                        "vintage": {
                            "model_version": 1,
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    },
                ],
                "records_sha256": (
                    "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a"
                ),
                "schema_version": 1,
                "shape": "document",
                "source_artifact_sha256": (
                    "4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78"
                ),
                "source_rows": 6,
                "table": "local_authority_yoy",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "local_authority_yoy relational": {
                "dataset_id": "ons-gross-median-weekly-pay",
                "records": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "model_version": 1,
                        "pay_year": 2022,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": None,
                        "record_id": (
                            "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2023,
                        "previous_weekly_pay_gbp": 100.0,
                        "previous_year": 2022,
                        "record_id": (
                            "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad933ddf1d55aa5521"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "record_id": (
                            "f7b7aacf9d8f5504390d78246447b0d45d9a88d759b514078be0d3a323097c5b"
                        ),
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
                        "model_version": 1,
                        "pay_year": 2025,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": 2024,
                        "record_id": (
                            "f054f2a44c23d7375d0f810635e759ce5f7f2b3b23ce01ad3d02a000f0e72fa0"
                        ),
                        "reference_date": "2025-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "B001",
                        "area_name": "Area B",
                        "model_version": 1,
                        "pay_year": 2022,
                        "previous_weekly_pay_gbp": None,
                        "previous_year": None,
                        "record_id": (
                            "811374e0f99af39e4285b3879100a8ffa7dceb36e83da8ab8b3d442cfcea59b6"
                        ),
                        "reference_date": "2022-04-01",
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 200.0,
                        "yoy_nominal_pct": None,
                    },
                    {
                        "area_code": "B001",
                        "area_name": "Area B",
                        "model_version": 1,
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 200.0,
                        "previous_year": 2022,
                        "record_id": (
                            "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f2264c590381568"
                        ),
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
                "records_sha256": (
                    "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                ),
                "schema_version": 1,
                "shape": "relational",
                "source_artifact_sha256": (
                    "4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78"
                ),
                "source_rows": 6,
                "table": "local_authority_yoy",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
        },
        "request_refusals": {
            "max_rows_0": "PublishPlanError: max_rows must be an integer from 1 to 100000",
            "max_rows_100001": "PublishPlanError: max_rows must be an integer from 1 to 100000",
            "max_rows_below_rows": (
                "PublishPlanError: curated Gold table exceeds the explicit max_rows budget"
            ),
            "max_rows_true": "PublishPlanError: max_rows must be an integer from 1 to 100000",
            "model_version_2": (
                "PublishPlanError: publishing requires exact v1 registry/source pins"
            ),
            "model_version_true": (
                "PublishPlanError: publishing requires exact v1 registry/source pins"
            ),
            "short_sha256": "PublishPlanError: publishing requires exact v1 registry/source pins",
            "uncurated_vintage": (
                "VintageNotFound: the requested pinned ONS pay vintage was not curated"
            ),
            "unknown_shape": "PublishPlanError: shape must be relational or document",
            "unknown_table": (
                "PublishPlanError: table must be geography_year or local_authority_yoy"
            ),
            "upper_case_commit": (
                "PublishPlanError: publishing requires exact v1 registry/source pins"
            ),
        },
        "validated_is_plan": {
            "document": True,
            "relational": True,
        },
        "validation_refusals": {
            "area_counts": "PublishPlanError: curated Gold area-count measures do not reconcile",
            "bad_artifact_sha256": (
                "PublishPlanError: publishing plan metadata or row count is invalid"
            ),
            "bad_pins": "PublishPlanError: publishing requires exact v1 registry/source pins",
            "boolean_count": "PublishPlanError: curated Gold data contains an unsafe scalar",
            "changed_key": (
                "PublishPlanError: publishing plan contains an invalid or duplicate record ID"
            ),
            "changed_value": "PublishPlanError: publishing plan record fingerprint does not match",
            "document_data": "PublishPlanError: document record metadata or fields are invalid",
            "document_fields": (
                "PublishPlanError: document record fields differ from the v1 contract"
            ),
            "document_table": "PublishPlanError: document record metadata or fields are invalid",
            "document_value": (
                "PublishPlanError: publishing plan record fingerprint does not match"
            ),
            "document_vintage": "PublishPlanError: document record metadata or fields are invalid",
            "document_vintage_type": (
                "PublishPlanError: document record metadata or fields are invalid"
            ),
            "duplicate": (
                "PublishPlanError: publishing plan contains an invalid or duplicate record ID"
            ),
            "extra_column": (
                "PublishPlanError: relational record columns differ from the v1 contract"
            ),
            "fingerprint": "PublishPlanError: publishing plan record fingerprint does not match",
            "missing_column": (
                "PublishPlanError: relational record columns differ from the v1 contract"
            ),
            "missing_key": "PublishPlanError: curated Gold row has a missing business key",
            "model_pin": "PublishPlanError: relational record model pin is invalid",
            "non_finite": "PublishPlanError: curated Gold data contains an unsafe scalar",
            "not_a_plan": "PublishPlanError: expected a versioned ONS publishing plan",
            "not_a_record": "PublishPlanError: publishing plan must contain plain record objects",
            "nullable_missing": "PublishPlanError: non-nullable Gold field is missing: area_name",
            "other_dataset": "PublishPlanError: publishing plan metadata or row count is invalid",
            "provenance": (
                "PublishPlanError: curated Gold row does not match its pinned provenance"
            ),
            "record_id": "PublishPlanError: record ID must be a SHA-256 hex string",
            "records_list": "PublishPlanError: publishing plan metadata or row count is invalid",
            "reference_date_basic": (
                "PublishPlanError: reference_date must be canonical YYYY-MM-DD"
            ),
            "reference_date_invalid": (
                "PublishPlanError: reference_date must be an ISO calendar date"
            ),
            "reference_date_text": "PublishPlanError: reference_date must be an ISO calendar date",
            "row_count": "PublishPlanError: publishing plan metadata or row count is invalid",
            "schema_version_2": (
                "PublishPlanError: publishing plan metadata or row count is invalid"
            ),
            "wrong_shape": "PublishPlanError: sink requires a document publishing plan",
            "wrong_type": "PublishPlanError: curated Gold field has an unexpected type: pay_year",
        },
    },
    "plan_cli": {
        "bad_sha256": {
            "status": 2,
            "stderr": (
                "data-platform-lab ons-pay-publish-plan: error: publishing "
                "requires exact v1 registry/source pins"
            ),
            "stdout": "",
        },
        "geography_year_relational": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "table": "geography_year",\n'
                '  "shape": "relational",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "source_artifact_sha256": '
                '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                '  "source_rows": 5,\n'
                '  "records_sha256": "009a7587b56ff75b179bf82f06c73d665b0655fc427'
                '5e9bbc2a3ae6ccacff919",\n'
                '  "records": [\n'
                "    {\n"
                '      "record_id": "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018'
                'e05b1d43a2cd06baa39c",\n'
                '      "model_version": 1,\n'
                '      "geography": "Local Authority District",\n'
                '      "pay_year": 2022,\n'
                '      "areas_total": 2,\n'
                '      "areas_with_pay": 2,\n'
                '      "areas_without_pay": 0,\n'
                '      "min_area_weekly_pay_gbp": 100.0,\n'
                '      "median_area_weekly_pay_gbp": 150.0,\n'
                '      "max_area_weekly_pay_gbp": 200.0,\n'
                '      "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "    },\n"
                "    {\n"
                '      "record_id": "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf56'
                '0d0db61c58c6904d06f1",\n'
                '      "model_version": 1,\n'
                '      "geography": "Local Authority District",\n'
                '      "pay_year": 2023,\n'
                '      "areas_total": 1,\n'
                '      "areas_with_pay": 1,\n'
                '      "areas_without_pay": 0,\n'
                '      "min_area_weekly_pay_gbp": 110.0,\n'
                '      "median_area_weekly_pay_gbp": 110.0,\n'
                '      "max_area_weekly_pay_gbp": 110.0,\n'
                '      "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "    },\n"
                "    {\n"
                '      "record_id": "1ba04965eb7de635fa0bdf04a74df14192263a61a472'
                '74e40ac324ffb106afb7",\n'
                '      "model_version": 1,\n'
                '      "geography": "Local Authority District",\n'
                '      "pay_year": 2024,\n'
                '      "areas_total": 2,\n'
                '      "areas_with_pay": 1,\n'
                '      "areas_without_pay": 1,\n'
                '      "min_area_weekly_pay_gbp": 220.5,\n'
                '      "median_area_weekly_pay_gbp": 220.5,\n'
                '      "max_area_weekly_pay_gbp": 220.5,\n'
                '      "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "    },\n"
                "    {\n"
                '      "record_id": "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1f'
                'fab36e7ca4270861ac6e",\n'
                '      "model_version": 1,\n'
                '      "geography": "Local Authority District",\n'
                '      "pay_year": 2025,\n'
                '      "areas_total": 1,\n'
                '      "areas_with_pay": 1,\n'
                '      "areas_without_pay": 0,\n'
                '      "min_area_weekly_pay_gbp": 130.0,\n'
                '      "median_area_weekly_pay_gbp": 130.0,\n'
                '      "max_area_weekly_pay_gbp": 130.0,\n'
                '      "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "    },\n"
                "    {\n"
                '      "record_id": "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370'
                'ca3a8c90bebdc94e3836",\n'
                '      "model_version": 1,\n'
                '      "geography": "Region",\n'
                '      "pay_year": 2023,\n'
                '      "areas_total": 1,\n'
                '      "areas_with_pay": 1,\n'
                '      "areas_without_pay": 0,\n'
                '      "min_area_weekly_pay_gbp": 500.0,\n'
                '      "median_area_weekly_pay_gbp": 500.0,\n'
                '      "max_area_weekly_pay_gbp": 500.0,\n'
                '      "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "local_authority_yoy_document": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "table": "local_authority_yoy",\n'
                '  "shape": "document",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "source_artifact_sha256": '
                '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                '  "source_rows": 6,\n'
                '  "records_sha256": "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617'
                '334b2f0c9975122ef653a",\n'
                '  "records": [\n'
                "    {\n"
                '      "_id": "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc463'
                '2cfb026a05887d",\n'
                '      "schema_version": 1,\n'
                '      "dataset_id": "ons-gross-median-weekly-pay",\n'
                '      "table": "local_authority_yoy",\n'
                '      "vintage": {\n'
                '        "model_version": 1,\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "      },\n"
                '      "data": {\n'
                '        "area_code": "A001",\n'
                '        "area_name": "Area A",\n'
                '        "reference_date": "2022-04-01",\n'
                '        "pay_year": 2022,\n'
                '        "weekly_pay_gbp": 100.0,\n'
                '        "status_code": null,\n'
                '        "previous_year": null,\n'
                '        "previous_weekly_pay_gbp": null,\n'
                '        "yoy_nominal_pct": null,\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "      }\n"
                "    },\n"
                "    {\n"
                '      "_id": "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad93'
                '3ddf1d55aa5521",\n'
                '      "schema_version": 1,\n'
                '      "dataset_id": "ons-gross-median-weekly-pay",\n'
                '      "table": "local_authority_yoy",\n'
                '      "vintage": {\n'
                '        "model_version": 1,\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "      },\n"
                '      "data": {\n'
                '        "area_code": "A001",\n'
                '        "area_name": "Area A",\n'
                '        "reference_date": "2023-04-01",\n'
                '        "pay_year": 2023,\n'
                '        "weekly_pay_gbp": 110.0,\n'
                '        "status_code": null,\n'
                '        "previous_year": 2022,\n'
                '        "previous_weekly_pay_gbp": 100.0,\n'
                '        "yoy_nominal_pct": 10.000000000000009,\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "      }\n"
                "    },\n"
                "    {\n"
                '      "_id": "f7b7aacf9d8f5504390d78246447b0d45d9a88d759b514078b'
                'e0d3a323097c5b",\n'
                '      "schema_version": 1,\n'
                '      "dataset_id": "ons-gross-median-weekly-pay",\n'
                '      "table": "local_authority_yoy",\n'
                '      "vintage": {\n'
                '        "model_version": 1,\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "      },\n"
                '      "data": {\n'
                '        "area_code": "A001",\n'
                '        "area_name": "Area A",\n'
                '        "reference_date": "2024-04-01",\n'
                '        "pay_year": 2024,\n'
                '        "weekly_pay_gbp": null,\n'
                '        "status_code": "x",\n'
                '        "previous_year": 2023,\n'
                '        "previous_weekly_pay_gbp": 110.0,\n'
                '        "yoy_nominal_pct": null,\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "      }\n"
                "    },\n"
                "    {\n"
                '      "_id": "f054f2a44c23d7375d0f810635e759ce5f7f2b3b23ce01ad3d'
                '02a000f0e72fa0",\n'
                '      "schema_version": 1,\n'
                '      "dataset_id": "ons-gross-median-weekly-pay",\n'
                '      "table": "local_authority_yoy",\n'
                '      "vintage": {\n'
                '        "model_version": 1,\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "      },\n"
                '      "data": {\n'
                '        "area_code": "A001",\n'
                '        "area_name": "Area A",\n'
                '        "reference_date": "2025-04-01",\n'
                '        "pay_year": 2025,\n'
                '        "weekly_pay_gbp": 130.0,\n'
                '        "status_code": null,\n'
                '        "previous_year": 2024,\n'
                '        "previous_weekly_pay_gbp": null,\n'
                '        "yoy_nominal_pct": null,\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "      }\n"
                "    },\n"
                "    {\n"
                '      "_id": "811374e0f99af39e4285b3879100a8ffa7dceb36e83da8ab8b'
                '3d442cfcea59b6",\n'
                '      "schema_version": 1,\n'
                '      "dataset_id": "ons-gross-median-weekly-pay",\n'
                '      "table": "local_authority_yoy",\n'
                '      "vintage": {\n'
                '        "model_version": 1,\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "      },\n"
                '      "data": {\n'
                '        "area_code": "B001",\n'
                '        "area_name": "Area B",\n'
                '        "reference_date": "2022-04-01",\n'
                '        "pay_year": 2022,\n'
                '        "weekly_pay_gbp": 200.0,\n'
                '        "status_code": null,\n'
                '        "previous_year": null,\n'
                '        "previous_weekly_pay_gbp": null,\n'
                '        "yoy_nominal_pct": null,\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "      }\n"
                "    },\n"
                "    {\n"
                '      "_id": "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f'
                '2264c590381568",\n'
                '      "schema_version": 1,\n'
                '      "dataset_id": "ons-gross-median-weekly-pay",\n'
                '      "table": "local_authority_yoy",\n'
                '      "vintage": {\n'
                '        "model_version": 1,\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "      },\n"
                '      "data": {\n'
                '        "area_code": "B001",\n'
                '        "area_name": "Area B",\n'
                '        "reference_date": "2024-04-01",\n'
                '        "pay_year": 2024,\n'
                '        "weekly_pay_gbp": 220.5,\n'
                '        "status_code": null,\n'
                '        "previous_year": 2022,\n'
                '        "previous_weekly_pay_gbp": 200.0,\n'
                '        "yoy_nominal_pct": null,\n'
                '        "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",\n'
                '        "registry_commit": '
                '"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"\n'
                "      }\n"
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "max_rows_0": {
            "status": 2,
            "stderr": (
                "data-platform-lab ons-pay-publish-plan: error: max_rows must be "
                "an integer from 1 to 100000"
            ),
            "stdout": "",
        },
        "max_rows_below_rows": {
            "status": 2,
            "stderr": (
                "data-platform-lab ons-pay-publish-plan: error: curated Gold "
                "table exceeds the explicit max_rows budget"
            ),
            "stdout": "",
        },
        "uncurated_vintage": {
            "status": 2,
            "stderr": (
                "data-platform-lab ons-pay-publish-plan: error: the requested "
                "pinned ONS pay vintage was not curated"
            ),
            "stdout": "",
        },
    },
    "publish_cli": {
        "argument_refusals": {
            "abbreviated_flag": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Invalid or missing arguments; use '
                    'data-platform-lab ons-pay-publish --help."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "apply_and_verify": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Invalid or missing arguments; use '
                    'data-platform-lab ons-pay-publish --help."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "attempt_not_canonical": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "--attempt-id must be a canonical UUID."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "attempt_without_record": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Evidence options require --apply --record-evidence."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "bad_target": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "target ID must be 1-64 lowercase letters, '
                    'digits, underscores or hyphens, starting with a letter"\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "baseline_not_canonical": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "--baseline-attempt-id must be a canonical UUID."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "baseline_without_verify": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "--baseline-attempt-id requires --verify."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "env_file_for_mongodb": {
                "calls": [],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "--env-file is only supported for PostgreSQL."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "model_version_2": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Invalid or missing arguments; use '
                    'data-platform-lab ons-pay-publish --help."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "record_without_apply": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Evidence options require --apply --record-evidence."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "timeout_0": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Timeouts require PostgreSQL and integer '
                    'milliseconds from 1 to 2147483647."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "timeout_text": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Invalid or missing arguments; use '
                    'data-platform-lab ons-pay-publish --help."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "timeout_too_large": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Timeouts require PostgreSQL and integer '
                    'milliseconds from 1 to 2147483647."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "timeouts_for_mongodb": {
                "calls": [],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Timeouts require PostgreSQL and integer '
                    'milliseconds from 1 to 2147483647."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "timeouts_with_injected_handle": {
                "calls": [],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Timeout flags require a CLI-owned PostgreSQL '
                    'connection."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "timeouts_with_injected_preview": {
                "calls": [],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "unknown_sink": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": null,\n'
                    '  "status": "failed",\n'
                    '  "sink": null,\n'
                    '  "table": null,\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "invalid_arguments",\n'
                    '    "message": "Invalid or missing arguments; use '
                    'data-platform-lab ons-pay-publish --help."\n'
                    "  }\n"
                    "}\n"
                ),
            },
        },
        "baseline": {
            "accepted": {
                "calls": [
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null,\n'
                    '  "baseline": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000065",\n'
                    '    "record_sha256": '
                    '"d2c88bb85f6d7d62c737cbb26eca95ec705d26171574d27482a46ffd3cdbfabd",\n'
                    '    "accepted_at": "2026-12-07T12:01:11+00:00"\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "accepted_drifted": {
                "calls": [
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 3,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "rejected",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": false,\n'
                    '    "missing_count": 1,\n'
                    '    "unexpected_count": 1,\n'
                    '    "changed_record_count": 1,\n'
                    '    "changed_field_count": 1\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "reconciliation_failed",\n'
                    '    "message": "Sink vintage differs from the source plan."\n'
                    "  },\n"
                    '  "baseline": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000065",\n'
                    '    "record_sha256": '
                    '"d2c88bb85f6d7d62c737cbb26eca95ec705d26171574d27482a46ffd3cdbfabd",\n'
                    '    "accepted_at": "2026-12-07T12:01:11+00:00"\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "other_target": {
                "calls": [],
                "status": 5,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "evidence_error",\n'
                    '    "message": "Cannot validate accepted baseline; no sink I/O."\n'
                    "  },\n"
                    '  "target_id": "example-target"\n'
                    "}\n"
                ),
            },
            "rejected": {
                "calls": [],
                "status": 5,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "evidence_error",\n'
                    '    "message": "Cannot validate accepted baseline; no sink I/O."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "unknown": {
                "calls": [],
                "status": 5,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "evidence_error",\n'
                    '    "message": "Cannot validate accepted baseline; no sink I/O."\n'
                    "  }\n"
                    "}\n"
                ),
            },
        },
        "evidence": {
            "accepted": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "records_accepted": 6,\n'
                    '    "sink": "postgresql",\n'
                    '    "sink_snapshot_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "status": "accepted",\n'
                    '    "table": "local_authority_yoy",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    }\n"
                    "  },\n"
                    '  "error": null,\n'
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000065",\n'
                    '    "record_sha256": '
                    '"d2c88bb85f6d7d62c737cbb26eca95ec705d26171574d27482a46ffd3cdbfabd",\n'
                    '    "replayed": false\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "archive": {
                "content_addressed": True,
                "names": [
                    ".publication.lock",
                    "0fba1f4ee8e41071285d8fdb649c791c307e317281102b62e2d0150d01d7c907.json",
                    "25cdcbd5bcdf745eaca8aa2bb5c86722c392eaf403ee25ec98f5458670f04b19.json",
                    "b8939330e184729394d363e2095a47db6b8e6ef0b35b40f7782e9a401a57156d.json",
                    "cf31ce11b33cbeeb0c8a52d03eeb77a20f3bb0cc8f5f194a8e45fd87232d4f5b.json",
                    "d2c88bb85f6d7d62c737cbb26eca95ec705d26171574d27482a46ffd3cdbfabd.json",
                    "f5d67fca6cd0e8a20beb5c71b47b67fa571e0dee1060a6ed8204818a2092b1e8.json",
                ],
            },
            "attempt_of_other_publication": {
                "calls": [],
                "status": 5,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919",\n'
                    '    "expected_sink_sha256": '
                    '"483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "evidence_error",\n'
                    '    "message": "Cannot prepare publication evidence; no sink I/O."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "attempt_of_other_target": {
                "calls": [],
                "status": 5,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "evidence_error",\n'
                    '    "message": "Cannot prepare publication evidence; no sink I/O."\n'
                    "  },\n"
                    '  "target_id": "example-target"\n'
                    "}\n"
                ),
            },
            "configuration_error": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Set ONS_PAY_POSTGRES_DSN, '
                    "DATABASE_URL_UNPOOLED, or DATABASE_URL before --apply/--verify, "
                    'or supply --env-file for Neon."\n'
                    "  },\n"
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000068",\n'
                    '    "record_sha256": '
                    '"cf31ce11b33cbeeb0c8a52d03eeb77a20f3bb0cc8f5f194a8e45fd87232d4f5b",\n'
                    '    "replayed": false\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "failed": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  },\n"
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000066",\n'
                    '    "record_sha256": '
                    '"25cdcbd5bcdf745eaca8aa2bb5c86722c392eaf403ee25ec98f5458670f04b19",\n'
                    '    "replayed": false\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "failed_replayed": {
                "calls": [],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "applied": null,\n'
                    '    "observed": null,\n'
                    '    "source": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null,\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Recorded publication attempt did not succeed."\n'
                    "  },\n"
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000066",\n'
                    '    "record_sha256": '
                    '"25cdcbd5bcdf745eaca8aa2bb5c86722c392eaf403ee25ec98f5458670f04b19",\n'
                    '    "replayed": true\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "generated_attempt": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "records_accepted": 6,\n'
                    '    "sink": "postgresql",\n'
                    '    "sink_snapshot_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "status": "accepted",\n'
                    '    "table": "local_authority_yoy",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    }\n"
                    "  },\n"
                    '  "error": null,\n'
                    '  "target_id": "example-target",\n'
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-00000000000c",\n'
                    '    "record_sha256": '
                    '"0fba1f4ee8e41071285d8fdb649c791c307e317281102b62e2d0150d01d7c907",\n'
                    '    "replayed": false\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "mongodb_target": {
                "calls": [
                    [
                        "replace_one",
                        {
                            "_id": (
                                "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c"
                            ),
                        },
                        "sha256:2fd914fa334f9b8e47251fce47c9f6885f33be22f9c41f833b5dd7278c93210b",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1"
                            ),
                        },
                        "sha256:126b28ca239e8073d5dbc5055db675ae5723b29fb53b491165e15fcf8f7c410f",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7"
                            ),
                        },
                        "sha256:1fb649e6ee65bd60b50c1d245b38a2d8b692f8ca518485944fc6cb3e33970d87",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e"
                            ),
                        },
                        "sha256:fc440f3025564af2b9e5d68bdf7b6869022800e60a5b7db0580586dfc7af7849",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836"
                            ),
                        },
                        "sha256:4734e255f6ac773644175e94487637d7d0a5f0b514edb175acb1a1f6e659ebfc",
                        True,
                    ],
                    [
                        "find",
                        "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                    ],
                    [
                        "limit",
                        100001,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": 5,\n'
                    '    "observed": 5\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "records_accepted": 5,\n'
                    '    "sink": "mongodb",\n'
                    '    "sink_snapshot_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "status": "accepted",\n'
                    '    "table": "geography_year",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    }\n"
                    "  },\n"
                    '  "error": null,\n'
                    '  "target_id": "example-target",\n'
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000069",\n'
                    '    "record_sha256": '
                    '"b8939330e184729394d363e2095a47db6b8e6ef0b35b40f7782e9a401a57156d",\n'
                    '    "replayed": false\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "rejected": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 3,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "rejected",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": false,\n'
                    '    "missing_count": 1,\n'
                    '    "unexpected_count": 1,\n'
                    '    "changed_record_count": 1,\n'
                    '    "changed_field_count": 1\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "acceptance_rejected",\n'
                    '    "message": "Publication evidence did not pass the '
                    'acceptance gate."\n'
                    "  },\n"
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000067",\n'
                    '    "record_sha256": '
                    '"f5d67fca6cd0e8a20beb5c71b47b67fa571e0dee1060a6ed8204818a2092b1e8",\n'
                    '    "replayed": false\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "replayed": {
                "calls": [],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "applied": 6,\n'
                    '    "observed": 6,\n'
                    '    "source": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "changed_field_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "missing_count": 0,\n'
                    '    "passed": true,\n'
                    '    "unexpected_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "records_accepted": 6,\n'
                    '    "sink": "postgresql",\n'
                    '    "sink_snapshot_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "status": "accepted",\n'
                    '    "table": "local_authority_yoy",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    }\n"
                    "  },\n"
                    '  "error": null,\n'
                    '  "evidence": {\n'
                    '    "attempt_id": "00000000-0000-0000-0000-000000000065",\n'
                    '    "record_sha256": '
                    '"d2c88bb85f6d7d62c737cbb26eca95ec705d26171574d27482a46ffd3cdbfabd",\n'
                    '    "replayed": true\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "source_invalid": {
                "calls": [],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "source_validation_failed",\n'
                    '    "message": "Source pins, row budget or curated files are '
                    'invalid."\n'
                    "  }\n"
                    "}\n"
                ),
            },
        },
        "injected": {
            "apply_mongodb": {
                "calls": [
                    [
                        "replace_one",
                        {
                            "_id": (
                                "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c"
                            ),
                        },
                        "sha256:2fd914fa334f9b8e47251fce47c9f6885f33be22f9c41f833b5dd7278c93210b",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1"
                            ),
                        },
                        "sha256:126b28ca239e8073d5dbc5055db675ae5723b29fb53b491165e15fcf8f7c410f",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7"
                            ),
                        },
                        "sha256:1fb649e6ee65bd60b50c1d245b38a2d8b692f8ca518485944fc6cb3e33970d87",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e"
                            ),
                        },
                        "sha256:fc440f3025564af2b9e5d68bdf7b6869022800e60a5b7db0580586dfc7af7849",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836"
                            ),
                        },
                        "sha256:4734e255f6ac773644175e94487637d7d0a5f0b514edb175acb1a1f6e659ebfc",
                        True,
                    ],
                    [
                        "find",
                        "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                    ],
                    [
                        "limit",
                        100001,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": 5,\n'
                    '    "observed": 5\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "sink": "mongodb",\n'
                    '    "table": "geography_year",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "records_accepted": 5,\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "sink_snapshot_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "status": "accepted"\n'
                    "  },\n"
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "apply_mongodb_unacknowledged": {
                "calls": [
                    [
                        "replace_one",
                        {
                            "_id": (
                                "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c"
                            ),
                        },
                        "sha256:2fd914fa334f9b8e47251fce47c9f6885f33be22f9c41f833b5dd7278c93210b",
                        True,
                    ],
                ],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "apply_postgresql": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "sink": "postgresql",\n'
                    '    "table": "local_authority_yoy",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "records_accepted": 6,\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "sink_snapshot_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "status": "accepted"\n'
                    "  },\n"
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "apply_postgresql_drifted": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 3,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "rejected",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": false,\n'
                    '    "missing_count": 1,\n'
                    '    "unexpected_count": 1,\n'
                    '    "changed_record_count": 1,\n'
                    '    "changed_field_count": 1\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "acceptance_rejected",\n'
                    '    "message": "Publication evidence did not pass the '
                    'acceptance gate."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "apply_postgresql_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "mongodb_handle_for_postgresql": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "A MongoDB handle cannot serve a PostgreSQL '
                    'operation."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "postgresql_handle_for_mongodb": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "A PostgreSQL handle cannot serve a MongoDB '
                    'operation."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "verify_mongodb": {
                "calls": [
                    [
                        "find",
                        "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                    ],
                    [
                        "limit",
                        100001,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": null,\n'
                    '    "observed": 5\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "verify_mongodb_malformed": {
                "calls": [
                    [
                        "find",
                        "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                    ],
                    [
                        "limit",
                        100001,
                    ],
                ],
                "status": 3,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "rejected",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "reconciliation_failed",\n'
                    '    "message": "Sink data could not be safely reconciled."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "verify_postgresql": {
                "calls": [
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "verify_postgresql_drifted": {
                "calls": [
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "status": 3,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "rejected",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": false,\n'
                    '    "missing_count": 1,\n'
                    '    "unexpected_count": 1,\n'
                    '    "changed_record_count": 1,\n'
                    '    "changed_field_count": 1\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "reconciliation_failed",\n'
                    '    "message": "Sink vintage differs from the source plan."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "verify_postgresql_fails": {
                "calls": [
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                ],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
        },
        "no_analytics": {
            "status": 2,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "verify",\n'
                '  "status": "failed",\n'
                '  "sink": "postgresql",\n'
                '  "table": "local_authority_yoy",\n'
                '  "vintage": null,\n'
                '  "counts": {\n'
                '    "source": null,\n'
                '    "applied": null,\n'
                '    "observed": null\n'
                "  },\n"
                '  "fingerprints": {\n'
                '    "source_artifact_sha256": null,\n'
                '    "source_plan_sha256": null,\n'
                '    "expected_sink_sha256": null,\n'
                '    "observed_sink_sha256": null\n'
                "  },\n"
                '  "reconciliation": null,\n'
                '  "acceptance": null,\n'
                '  "error": {\n'
                '    "code": "configuration_error",\n'
                '    "message": "Install the analytics or serving extra first."\n'
                "  }\n"
                "}\n"
            ),
        },
        "owned": {
            "apply_mongodb": {
                "calls": [
                    [
                        "import_module",
                        "pymongo",
                    ],
                    [
                        "MongoClient",
                        "mongodb://example.invalid:27017",
                        {
                            "connectTimeoutMS": 10000,
                            "retryReads": False,
                            "retryWrites": False,
                            "serverSelectionTimeoutMS": 10000,
                            "socketTimeoutMS": 30000,
                        },
                    ],
                    [
                        "select",
                        "example_db",
                    ],
                    [
                        "select",
                        "ons_pay_geography_year",
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c"
                            ),
                        },
                        "sha256:2fd914fa334f9b8e47251fce47c9f6885f33be22f9c41f833b5dd7278c93210b",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1"
                            ),
                        },
                        "sha256:126b28ca239e8073d5dbc5055db675ae5723b29fb53b491165e15fcf8f7c410f",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7"
                            ),
                        },
                        "sha256:1fb649e6ee65bd60b50c1d245b38a2d8b692f8ca518485944fc6cb3e33970d87",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e"
                            ),
                        },
                        "sha256:fc440f3025564af2b9e5d68bdf7b6869022800e60a5b7db0580586dfc7af7849",
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836"
                            ),
                        },
                        "sha256:4734e255f6ac773644175e94487637d7d0a5f0b514edb175acb1a1f6e659ebfc",
                        True,
                    ],
                    [
                        "find",
                        "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                    ],
                    [
                        "limit",
                        100001,
                    ],
                    [
                        "close",
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": 5,\n'
                    '    "observed": 5\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "sink": "mongodb",\n'
                    '    "table": "geography_year",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "records_accepted": 5,\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "sink_snapshot_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "status": "accepted"\n'
                    "  },\n"
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "apply_postgresql_timeouts": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "set_config",
                        "SELECT pg_catalog.set_config(%s, %s, false)",
                        [
                            "statement_timeout",
                            "5000ms",
                        ],
                    ],
                    [
                        "result.close",
                    ],
                    [
                        "set_config",
                        "SELECT pg_catalog.set_config(%s, %s, false)",
                        [
                            "lock_timeout",
                            "1000ms",
                        ],
                    ],
                    [
                        "result.close",
                    ],
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": False,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "accepted",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": {\n'
                    '    "sink": "postgresql",\n'
                    '    "table": "local_authority_yoy",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "records_accepted": 6,\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "sink_snapshot_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "status": "accepted"\n'
                    "  },\n"
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "blank_environment": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": True,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "close_fails": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": False,
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "close_fails_after_error": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": False,
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": 6,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": false,\n'
                    '    "missing_count": 1,\n'
                    '    "unexpected_count": 1,\n'
                    '    "changed_record_count": 1,\n'
                    '    "changed_field_count": 1\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "configure_fails": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "set_config",
                        "SELECT pg_catalog.set_config(%s, %s, false)",
                        [
                            "statement_timeout",
                            "5000ms",
                        ],
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": False,
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "connect_fails": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
                    ],
                    [
                        "connect",
                        "postgresql://example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                ],
                "read_only": False,
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "env_file": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": True,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "environment_before_env_file": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
                    ],
                    [
                        "connect",
                        "postgresql://example-pooler.example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": True,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "invalid_env_file": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Invalid Neon environment file: '
                    'invalid-settings.txt:2: duplicate setting DATABASE_URL."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "missing_env_file": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Cannot read the selected Neon environment file."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "missing_psycopg": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
                    ],
                ],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Install the psycopg driver for this sink."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "missing_pymongo": {
                "calls": [
                    [
                        "import_module",
                        "pymongo",
                    ],
                ],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Install the pymongo driver for this sink."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "mongodb_client_fails": {
                "calls": [
                    [
                        "import_module",
                        "pymongo",
                    ],
                    [
                        "MongoClient",
                        "mongodb://example.invalid:27017",
                        {
                            "connectTimeoutMS": 10000,
                            "retryReads": False,
                            "retryWrites": False,
                            "serverSelectionTimeoutMS": 10000,
                            "socketTimeoutMS": 30000,
                        },
                    ],
                ],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "no_mongodb_database": {
                "calls": [],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Set ONS_PAY_MONGODB_DATABASE before --apply or '
                    '--verify."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "no_mongodb_uri": {
                "calls": [],
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Set ONS_PAY_MONGODB_URI before --apply or --verify."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "no_postgresql_settings": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "configuration_error",\n'
                    '    "message": "Set ONS_PAY_POSTGRES_DSN, '
                    "DATABASE_URL_UNPOOLED, or DATABASE_URL before --apply/--verify, "
                    'or supply --env-file for Neon."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "select_collection_fails": {
                "calls": [
                    [
                        "import_module",
                        "pymongo",
                    ],
                    [
                        "MongoClient",
                        "mongodb://example.invalid:27017",
                        {
                            "connectTimeoutMS": 10000,
                            "retryReads": False,
                            "retryWrites": False,
                            "serverSelectionTimeoutMS": 10000,
                            "socketTimeoutMS": 30000,
                        },
                    ],
                    [
                        "select",
                        "example_db",
                    ],
                    [
                        "close",
                    ],
                ],
                "status": 4,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "database_error",\n'
                    '    "message": "Sink operation failed; writes may already be '
                    'visible."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "verify_mongodb": {
                "calls": [
                    [
                        "import_module",
                        "pymongo",
                    ],
                    [
                        "MongoClient",
                        "mongodb://example.invalid:27017",
                        {
                            "connectTimeoutMS": 10000,
                            "retryReads": False,
                            "retryWrites": False,
                            "serverSelectionTimeoutMS": 10000,
                            "socketTimeoutMS": 30000,
                        },
                    ],
                    [
                        "select",
                        "example_db",
                    ],
                    [
                        "select",
                        "ons_pay_local_authority_yoy",
                    ],
                    [
                        "find",
                        "sha256:a73ff9a2d3d342945519a9c968cbc6d09a384cfcf4b53ebdaeaacdb1a97e4202",
                    ],
                    [
                        "limit",
                        100001,
                    ],
                    [
                        "close",
                    ],
                ],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a",\n'
                    '    "expected_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee",\n'
                    '    "observed_sink_sha256": '
                    '"9c0aa34ed3b3eda43229366dacbf26770f4e2fdce8c5e2cb5161014827ecbbee"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "verify_postgresql_pooled": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
                    ],
                    [
                        "connect",
                        "postgresql://example-pooler.example.invalid/example_db",
                        {
                            "autocommit": False,
                            "connect_timeout": 10,
                        },
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": True,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "verify_postgresql_unpooled": {
                "calls": [
                    [
                        "import_module",
                        "psycopg",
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
                        "set_config",
                        "SELECT pg_catalog.set_config(%s, %s, false)",
                        [
                            "statement_timeout",
                            "2147483647ms",
                        ],
                    ],
                    [
                        "result.close",
                    ],
                    [
                        "select",
                        "sha256:cf1434d91ce73c87153a0343f0a70225e9f632db5c2d9d1889d9ad49698d2347",
                        "sha256:3304f6d22b2aa8b37595bc8d517bf098af6b4db2399f1f349f5e26e84e285e0d",
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                    [
                        "close",
                    ],
                ],
                "read_only": True,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "verify",\n'
                    '  "status": "verified",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": 6\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"\n'
                    "  },\n"
                    '  "reconciliation": {\n'
                    '    "passed": true,\n'
                    '    "missing_count": 0,\n'
                    '    "unexpected_count": 0,\n'
                    '    "changed_record_count": 0,\n'
                    '    "changed_field_count": 0\n'
                    "  },\n"
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
        },
        "preview": {
            "mongodb_target": {
                "calls": [],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "sink": "mongodb",\n'
                    '  "table": "geography_year",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 5,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"bb638a322ec728d4e47ff184401f5903228d8a01e57d3e13843071dbcbf9f9bf",\n'
                    '    "source_plan_sha256": '
                    '"146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5",\n'
                    '    "expected_sink_sha256": '
                    '"61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": null,\n'
                    '  "target_id": "example-target"\n'
                    "}\n"
                ),
            },
            "postgresql": {
                "calls": [],
                "read_only": False,
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
            "postgresql_injected": {
                "calls": [],
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "previewed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "counts": {\n'
                    '    "source": 6,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": '
                    '"4563373a2cf4b1ca136c4ac505ece1e94f780d29ba0fafac13da206ee9522d78",\n'
                    '    "source_plan_sha256": '
                    '"7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d",\n'
                    '    "expected_sink_sha256": '
                    '"712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7",\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": null\n'
                    "}\n"
                ),
            },
        },
        "source_refusals": {
            "bad_sha256": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "source_validation_failed",\n'
                    '    "message": "Source pins, row budget or curated files are '
                    'invalid."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "max_rows_0": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "preview",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "source_validation_failed",\n'
                    '    "message": "Source pins, row budget or curated files are '
                    'invalid."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "max_rows_below_rows": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "source_validation_failed",\n'
                    '    "message": "Source pins, row budget or curated files are '
                    'invalid."\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "uncurated_vintage": {
                "calls": [],
                "read_only": False,
                "status": 2,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "schema_version": 1,\n'
                    '  "operation": "apply",\n'
                    '  "status": "failed",\n'
                    '  "sink": "postgresql",\n'
                    '  "table": "local_authority_yoy",\n'
                    '  "vintage": null,\n'
                    '  "counts": {\n'
                    '    "source": null,\n'
                    '    "applied": null,\n'
                    '    "observed": null\n'
                    "  },\n"
                    '  "fingerprints": {\n'
                    '    "source_artifact_sha256": null,\n'
                    '    "source_plan_sha256": null,\n'
                    '    "expected_sink_sha256": null,\n'
                    '    "observed_sink_sha256": null\n'
                    "  },\n"
                    '  "reconciliation": null,\n'
                    '  "acceptance": null,\n'
                    '  "error": {\n'
                    '    "code": "source_validation_failed",\n'
                    '    "message": "Source pins, row budget or curated files are '
                    'invalid."\n'
                    "  }\n"
                    "}\n"
                ),
            },
        },
    },
    "reconcile": {
        "fingerprints": {
            "mongodb geography_year": (
                "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
            ),
            "postgresql geography_year": (
                "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
            ),
            "postgresql local_authority_yoy": (
                "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
            ),
            "unknown_sink": "ReconciliationError: unsupported sink for expected snapshot",
            "wrong_shape": "PublishPlanError: sink requires a relational publishing plan",
        },
        "mongodb": {
            "drifted": {
                "calls": [
                    [
                        "find",
                        {
                            "vintage.model_version": 1,
                            "vintage.registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "vintage.source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    ],
                    [
                        "limit",
                        100001,
                    ],
                ],
                "report": {
                    "changed_fields": {
                        "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c": [
                            "data.pay_year",
                            "note",
                        ],
                    },
                    "expected_count": 5,
                    "expected_sink_sha256": (
                        "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
                    ),
                    "missing_ids": [
                        "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7",
                    ],
                    "observed_count": 5,
                    "observed_sink_sha256": (
                        "bcb468055ffade450783233a9fe45cd4870bfb3758fc820417b30c69083436ac"
                    ),
                    "passed": False,
                    "sink": "mongodb",
                    "source_plan_sha256": (
                        "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
                    ),
                    "table": "geography_year",
                    "unexpected_ids": [
                        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                    ],
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "find_fails": {
                "calls": [
                    [
                        "find",
                        {
                            "vintage.model_version": 1,
                            "vintage.registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "vintage.source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    ],
                ],
                "report": "ReconciliationReadError: MongoDB reconciliation find failed",
            },
            "matching": {
                "calls": [
                    [
                        "find",
                        {
                            "vintage.model_version": 1,
                            "vintage.registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "vintage.source_sha256": (
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                            ),
                        },
                    ],
                    [
                        "limit",
                        100001,
                    ],
                ],
                "report": {
                    "changed_fields": {},
                    "expected_count": 5,
                    "expected_sink_sha256": (
                        "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
                    ),
                    "missing_ids": [],
                    "observed_count": 5,
                    "observed_sink_sha256": (
                        "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
                    ),
                    "passed": True,
                    "sink": "mongodb",
                    "source_plan_sha256": (
                        "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
                    ),
                    "table": "geography_year",
                    "unexpected_ids": [],
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
        },
        "mongodb_documents": {
            "date_value": "ReconciliationError: sink returned an unexpected date scalar",
            "duplicate_id": "ReconciliationError: sink returned duplicate record IDs",
            "invalid_id": "ReconciliationError: sink returned a missing or invalid record ID",
            "list_value": {
                "changed_fields": {
                    "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c": [
                        "note",
                    ],
                },
                "expected_count": 5,
                "expected_sink_sha256": (
                    "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
                ),
                "missing_ids": [],
                "observed_count": 5,
                "observed_sink_sha256": (
                    "eef3f7722c46b27ca4ac8b49aa8654e158e9d617f26ec7bc08eca8392eda0a1d"
                ),
                "passed": False,
                "sink": "mongodb",
                "source_plan_sha256": (
                    "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
                ),
                "table": "geography_year",
                "unexpected_ids": [],
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "non_finite": "ReconciliationError: sink returned a non-finite numeric value",
            "non_text_key": "ReconciliationError: sink returned a document with non-text keys",
            "not_a_document": "ReconciliationError: MongoDB sink returned a non-document row",
            "type_changed": {
                "changed_fields": {
                    "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c": [
                        "data.pay_year",
                    ],
                },
                "expected_count": 5,
                "expected_sink_sha256": (
                    "61d54fbc7dbdacb6c8724a0e0bcc2d4193214121ed02289d1a9e7212697720ec"
                ),
                "missing_ids": [],
                "observed_count": 5,
                "observed_sink_sha256": (
                    "a38a68f78d9371e4e5c7f396d818a3e01e032816be8e8fbcdbc08f0718cc34ba"
                ),
                "passed": False,
                "sink": "mongodb",
                "source_plan_sha256": (
                    "146b50ec532c57da75ec1ff9b7bc8fe7d75cc3cb15f01a182ad9ab5440d1bfd5"
                ),
                "table": "geography_year",
                "unexpected_ids": [],
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "unsupported_type": (
                "ReconciliationError: sink returned an unsupported or unsafe data type"
            ),
        },
        "postgresql": {
            "drifted": {
                "calls": [
                    [
                        "select",
                        (
                            "SELECT record_id, model_version, area_code, area_name, "
                            "reference_date, pay_year, weekly_pay_gbp, status_code, "
                            "previous_year, previous_weekly_pay_gbp, yoy_nominal_pct, "
                            "source_sha256, registry_commit FROM ons_pay_local_authority_yoy "
                            "WHERE model_version = %s AND registry_commit = %s AND "
                            "source_sha256 = %s ORDER BY record_id LIMIT %s"
                        ),
                        [
                            1,
                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                            100001,
                        ],
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "report": {
                    "changed_fields": {
                        "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad933ddf1d55aa5521": [
                            "pay_year",
                        ],
                    },
                    "expected_count": 6,
                    "expected_sink_sha256": (
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                    ),
                    "missing_ids": [
                        "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f2264c590381568",
                    ],
                    "observed_count": 6,
                    "observed_sink_sha256": (
                        "4256dd2f267f22122904197e8d1db13e5d9ce52e2e2f474817c15fc1a97ec476"
                    ),
                    "passed": False,
                    "sink": "postgresql",
                    "source_plan_sha256": (
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                    ),
                    "table": "local_authority_yoy",
                    "unexpected_ids": [
                        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                    ],
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "geography_year": {
                "calls": [
                    [
                        "select",
                        (
                            "SELECT record_id, model_version, geography, pay_year, "
                            "areas_total, areas_with_pay, areas_without_pay, "
                            "min_area_weekly_pay_gbp, median_area_weekly_pay_gbp, "
                            "max_area_weekly_pay_gbp, source_sha256, registry_commit FROM "
                            "ons_pay_geography_year WHERE model_version = %s AND "
                            "registry_commit = %s AND source_sha256 = %s ORDER BY record_id "
                            "LIMIT %s"
                        ),
                        [
                            1,
                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                            100001,
                        ],
                    ],
                    [
                        "fetchall",
                        5,
                    ],
                ],
                "report": {
                    "changed_fields": {},
                    "expected_count": 5,
                    "expected_sink_sha256": (
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                    ),
                    "missing_ids": [],
                    "observed_count": 5,
                    "observed_sink_sha256": (
                        "483f6cae269bcd147726ed5c951303e393b37adcb4288eb0b99738ead97dde59"
                    ),
                    "passed": True,
                    "sink": "postgresql",
                    "source_plan_sha256": (
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                    ),
                    "table": "geography_year",
                    "unexpected_ids": [],
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "matching": {
                "calls": [
                    [
                        "select",
                        (
                            "SELECT record_id, model_version, area_code, area_name, "
                            "reference_date, pay_year, weekly_pay_gbp, status_code, "
                            "previous_year, previous_weekly_pay_gbp, yoy_nominal_pct, "
                            "source_sha256, registry_commit FROM ons_pay_local_authority_yoy "
                            "WHERE model_version = %s AND registry_commit = %s AND "
                            "source_sha256 = %s ORDER BY record_id LIMIT %s"
                        ),
                        [
                            1,
                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                            100001,
                        ],
                    ],
                    [
                        "fetchall",
                        6,
                    ],
                ],
                "report": {
                    "changed_fields": {},
                    "expected_count": 6,
                    "expected_sink_sha256": (
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                    ),
                    "missing_ids": [],
                    "observed_count": 6,
                    "observed_sink_sha256": (
                        "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                    ),
                    "passed": True,
                    "sink": "postgresql",
                    "source_plan_sha256": (
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                    ),
                    "table": "local_authority_yoy",
                    "unexpected_ids": [],
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "select_fails": {
                "calls": [
                    [
                        "select",
                        (
                            "SELECT record_id, model_version, area_code, area_name, "
                            "reference_date, pay_year, weekly_pay_gbp, status_code, "
                            "previous_year, previous_weekly_pay_gbp, yoy_nominal_pct, "
                            "source_sha256, registry_commit FROM ons_pay_local_authority_yoy "
                            "WHERE model_version = %s AND registry_commit = %s AND "
                            "source_sha256 = %s ORDER BY record_id LIMIT %s"
                        ),
                        [
                            1,
                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                            100001,
                        ],
                    ],
                ],
                "report": "ReconciliationReadError: PostgreSQL reconciliation SELECT failed",
            },
        },
        "postgresql_rows": {
            "as_driver_returns": {
                "changed_fields": {},
                "expected_count": 6,
                "expected_sink_sha256": (
                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                ),
                "missing_ids": [],
                "observed_count": 6,
                "observed_sink_sha256": (
                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                ),
                "passed": True,
                "sink": "postgresql",
                "source_plan_sha256": (
                    "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                ),
                "table": "local_authority_yoy",
                "unexpected_ids": [],
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "date_elsewhere": "ReconciliationError: sink returned an unexpected date scalar",
            "duplicate_id": "ReconciliationError: sink returned duplicate record IDs",
            "integer_measure": {
                "changed_fields": {},
                "expected_count": 6,
                "expected_sink_sha256": (
                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                ),
                "missing_ids": [],
                "observed_count": 6,
                "observed_sink_sha256": (
                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                ),
                "passed": True,
                "sink": "postgresql",
                "source_plan_sha256": (
                    "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                ),
                "table": "local_authority_yoy",
                "unexpected_ids": [],
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "invalid_id": "ReconciliationError: sink returned a missing or invalid record ID",
            "large_integer_measure": {
                "changed_fields": {
                    "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d": [
                        "weekly_pay_gbp",
                    ],
                },
                "expected_count": 6,
                "expected_sink_sha256": (
                    "712464f9fd6a5e3376988701cab9469c0c0870213218da58581b09ca04fa51e7"
                ),
                "missing_ids": [],
                "observed_count": 6,
                "observed_sink_sha256": (
                    "8146c0ddb64b83d678ea2585dd69cfc74ea09443509d02989fc38d3a4ba3364c"
                ),
                "passed": False,
                "sink": "postgresql",
                "source_plan_sha256": (
                    "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                ),
                "table": "local_authority_yoy",
                "unexpected_ids": [],
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "list_row": "ReconciliationError: SQL sink returned an invalid result row",
            "non_finite": "ReconciliationError: sink returned a non-finite numeric value",
            "short_row": "ReconciliationError: SQL sink returned an invalid result row",
            "unsupported_type": (
                "ReconciliationError: sink returned an unsupported or unsafe data type"
            ),
        },
    },
    "sinks": {
        "mongodb": {
            "documents": {
                "calls": [
                    [
                        "replace_one",
                        {
                            "_id": (
                                "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d"
                            ),
                        },
                        {
                            "_id": (
                                "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d"
                            ),
                            "data": {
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
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "schema_version": 1,
                            "table": "local_authority_yoy",
                            "vintage": {
                                "model_version": 1,
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                            },
                        },
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad933ddf1d55aa5521"
                            ),
                        },
                        {
                            "_id": (
                                "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad933ddf1d55aa5521"
                            ),
                            "data": {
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
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "schema_version": 1,
                            "table": "local_authority_yoy",
                            "vintage": {
                                "model_version": 1,
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                            },
                        },
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "f7b7aacf9d8f5504390d78246447b0d45d9a88d759b514078be0d3a323097c5b"
                            ),
                        },
                        {
                            "_id": (
                                "f7b7aacf9d8f5504390d78246447b0d45d9a88d759b514078be0d3a323097c5b"
                            ),
                            "data": {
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
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "schema_version": 1,
                            "table": "local_authority_yoy",
                            "vintage": {
                                "model_version": 1,
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                            },
                        },
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "f054f2a44c23d7375d0f810635e759ce5f7f2b3b23ce01ad3d02a000f0e72fa0"
                            ),
                        },
                        {
                            "_id": (
                                "f054f2a44c23d7375d0f810635e759ce5f7f2b3b23ce01ad3d02a000f0e72fa0"
                            ),
                            "data": {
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
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "schema_version": 1,
                            "table": "local_authority_yoy",
                            "vintage": {
                                "model_version": 1,
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                            },
                        },
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "811374e0f99af39e4285b3879100a8ffa7dceb36e83da8ab8b3d442cfcea59b6"
                            ),
                        },
                        {
                            "_id": (
                                "811374e0f99af39e4285b3879100a8ffa7dceb36e83da8ab8b3d442cfcea59b6"
                            ),
                            "data": {
                                "area_code": "B001",
                                "area_name": "Area B",
                                "pay_year": 2022,
                                "previous_weekly_pay_gbp": None,
                                "previous_year": None,
                                "reference_date": "2022-04-01",
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                                "status_code": None,
                                "weekly_pay_gbp": 200.0,
                                "yoy_nominal_pct": None,
                            },
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "schema_version": 1,
                            "table": "local_authority_yoy",
                            "vintage": {
                                "model_version": 1,
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                            },
                        },
                        True,
                    ],
                    [
                        "replace_one",
                        {
                            "_id": (
                                "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f2264c590381568"
                            ),
                        },
                        {
                            "_id": (
                                "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f2264c590381568"
                            ),
                            "data": {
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
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "schema_version": 1,
                            "table": "local_authority_yoy",
                            "vintage": {
                                "model_version": 1,
                                "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "source_sha256": (
                                    "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                                ),
                            },
                        },
                        True,
                    ],
                ],
                "receipt": {
                    "records_applied": 6,
                    "records_sha256": (
                        "f27cbadfbbb1f07374e2b17fa5abd5558e65ea6d617334b2f0c9975122ef653a"
                    ),
                    "sink": "mongodb",
                    "table": "local_authority_yoy",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "relational_plan": {
                "calls": [],
                "receipt": "PublishPlanError: sink requires a document publishing plan",
            },
            "replace_fails": {
                "calls": [
                    [
                        "replace_one",
                        {
                            "_id": (
                                "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d"
                            ),
                        },
                        "sha256:7be90bf1f7497989e6d952a962798f79b76e038feb47a5619031a6bcc5d58cad",
                        True,
                    ],
                ],
                "receipt": (
                    "PublishSinkError: MongoDB publication incomplete; retry the "
                    "exact same pinned plan"
                ),
            },
            "unacknowledged": {
                "calls": [
                    [
                        "replace_one",
                        {
                            "_id": (
                                "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d"
                            ),
                        },
                        "sha256:7be90bf1f7497989e6d952a962798f79b76e038feb47a5619031a6bcc5d58cad",
                        True,
                    ],
                ],
                "receipt": (
                    "PublishSinkError: MongoDB publication incomplete; retry the "
                    "exact same pinned plan <- PublishSinkError: MongoDB did not "
                    "acknowledge a document replacement"
                ),
            },
        },
        "postgresql": {
            "autocommit": {
                "calls": [],
                "receipt": "PublishSinkError: PostgreSQL publishing requires autocommit=False",
            },
            "batch_size_0": {
                "calls": [],
                "receipt": (
                    "PublishPlanError: PostgreSQL batch_size must be an integer from 1 to 5000"
                ),
            },
            "batch_size_5001": {
                "calls": [],
                "receipt": (
                    "PublishPlanError: PostgreSQL batch_size must be an integer from 1 to 5000"
                ),
            },
            "batch_size_true": {
                "calls": [],
                "receipt": (
                    "PublishPlanError: PostgreSQL batch_size must be an integer from 1 to 5000"
                ),
            },
            "batches_of_4": {
                "calls": [
                    [
                        "execute",
                        (
                            "CREATE TABLE IF NOT EXISTS ons_pay_local_authority_yoy (\n"
                            "  record_id CHAR(64) NOT NULL,\n"
                            "  model_version INTEGER NOT NULL,\n"
                            "  area_code TEXT NOT NULL,\n"
                            "  area_name TEXT NOT NULL,\n"
                            "  reference_date DATE NOT NULL,\n"
                            "  pay_year INTEGER NOT NULL,\n"
                            "  weekly_pay_gbp DOUBLE PRECISION,\n"
                            "  status_code TEXT,\n"
                            "  previous_year INTEGER,\n"
                            "  previous_weekly_pay_gbp DOUBLE PRECISION,\n"
                            "  yoy_nominal_pct DOUBLE PRECISION,\n"
                            "  source_sha256 CHAR(64) NOT NULL,\n"
                            "  registry_commit CHAR(40) NOT NULL,\n"
                            "  PRIMARY KEY (record_id)\n"
                            ")"
                        ),
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        (
                            "INSERT INTO ons_pay_local_authority_yoy (record_id, "
                            "model_version, area_code, area_name, reference_date, pay_year, "
                            "weekly_pay_gbp, status_code, previous_year, "
                            "previous_weekly_pay_gbp, yoy_nominal_pct, source_sha256, "
                            "registry_commit) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, "
                            "%s, %s, %s, %s) ON CONFLICT (record_id) DO UPDATE SET "
                            "model_version = EXCLUDED.model_version, area_code = "
                            "EXCLUDED.area_code, area_name = EXCLUDED.area_name, "
                            "reference_date = EXCLUDED.reference_date, pay_year = "
                            "EXCLUDED.pay_year, weekly_pay_gbp = EXCLUDED.weekly_pay_gbp, "
                            "status_code = EXCLUDED.status_code, previous_year = "
                            "EXCLUDED.previous_year, previous_weekly_pay_gbp = "
                            "EXCLUDED.previous_weekly_pay_gbp, yoy_nominal_pct = "
                            "EXCLUDED.yoy_nominal_pct, source_sha256 = "
                            "EXCLUDED.source_sha256, registry_commit = EXCLUDED.registry_commit"
                        ),
                        [
                            [
                                "de1cbc2e15bb1e23053fd22643cb1cef0298d7ac194fbcc4632cfb026a05887d",
                                1,
                                "A001",
                                "Area A",
                                "date: 2022-04-01",
                                2022,
                                100.0,
                                None,
                                None,
                                None,
                                None,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "1537c387db529a0bf7bc10f75efa05824246c3e3a16a6bad933ddf1d55aa5521",
                                1,
                                "A001",
                                "Area A",
                                "date: 2023-04-01",
                                2023,
                                110.0,
                                None,
                                2022,
                                100.0,
                                10.000000000000009,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "f7b7aacf9d8f5504390d78246447b0d45d9a88d759b514078be0d3a323097c5b",
                                1,
                                "A001",
                                "Area A",
                                "date: 2024-04-01",
                                2024,
                                None,
                                "x",
                                2023,
                                110.0,
                                None,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "f054f2a44c23d7375d0f810635e759ce5f7f2b3b23ce01ad3d02a000f0e72fa0",
                                1,
                                "A001",
                                "Area A",
                                "date: 2025-04-01",
                                2025,
                                130.0,
                                None,
                                2024,
                                None,
                                None,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                        ],
                    ],
                    [
                        "executemany",
                        (
                            "INSERT INTO ons_pay_local_authority_yoy (record_id, "
                            "model_version, area_code, area_name, reference_date, pay_year, "
                            "weekly_pay_gbp, status_code, previous_year, "
                            "previous_weekly_pay_gbp, yoy_nominal_pct, source_sha256, "
                            "registry_commit) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, "
                            "%s, %s, %s, %s) ON CONFLICT (record_id) DO UPDATE SET "
                            "model_version = EXCLUDED.model_version, area_code = "
                            "EXCLUDED.area_code, area_name = EXCLUDED.area_name, "
                            "reference_date = EXCLUDED.reference_date, pay_year = "
                            "EXCLUDED.pay_year, weekly_pay_gbp = EXCLUDED.weekly_pay_gbp, "
                            "status_code = EXCLUDED.status_code, previous_year = "
                            "EXCLUDED.previous_year, previous_weekly_pay_gbp = "
                            "EXCLUDED.previous_weekly_pay_gbp, yoy_nominal_pct = "
                            "EXCLUDED.yoy_nominal_pct, source_sha256 = "
                            "EXCLUDED.source_sha256, registry_commit = EXCLUDED.registry_commit"
                        ),
                        [
                            [
                                "811374e0f99af39e4285b3879100a8ffa7dceb36e83da8ab8b3d442cfcea59b6",
                                1,
                                "B001",
                                "Area B",
                                "date: 2022-04-01",
                                2022,
                                200.0,
                                None,
                                None,
                                None,
                                None,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "49c831d9ea953d8bffd782ce5b7d21a028160e95c249ec611f2264c590381568",
                                1,
                                "B001",
                                "Area B",
                                "date: 2024-04-01",
                                2024,
                                220.5,
                                None,
                                2022,
                                200.0,
                                None,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                        ],
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                ],
                "receipt": {
                    "records_applied": 6,
                    "records_sha256": (
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                    ),
                    "sink": "postgresql",
                    "table": "local_authority_yoy",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "commit_and_rollback_fail": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "receipt": "PublishSinkError: PostgreSQL publication and rollback both failed",
            },
            "commit_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "receipt": (
                    "PublishSinkError: PostgreSQL publication failed; rollback "
                    "attempted, commit outcome may be unknown"
                ),
            },
            "cursor_close_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "receipt": (
                    "PublishSinkError: PostgreSQL publication failed; rollback "
                    "attempted, commit outcome may be unknown"
                ),
            },
            "cursor_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "receipt": (
                    "PublishSinkError: PostgreSQL publication failed; rollback "
                    "attempted, commit outcome may be unknown"
                ),
            },
            "document_plan": {
                "calls": [],
                "receipt": "PublishPlanError: sink requires a relational publishing plan",
            },
            "geography_year": {
                "calls": [
                    [
                        "execute",
                        (
                            "CREATE TABLE IF NOT EXISTS ons_pay_geography_year (\n"
                            "  record_id CHAR(64) NOT NULL,\n"
                            "  model_version INTEGER NOT NULL,\n"
                            "  geography TEXT NOT NULL,\n"
                            "  pay_year INTEGER NOT NULL,\n"
                            "  areas_total INTEGER NOT NULL,\n"
                            "  areas_with_pay INTEGER NOT NULL,\n"
                            "  areas_without_pay INTEGER NOT NULL,\n"
                            "  min_area_weekly_pay_gbp DOUBLE PRECISION,\n"
                            "  median_area_weekly_pay_gbp DOUBLE PRECISION,\n"
                            "  max_area_weekly_pay_gbp DOUBLE PRECISION,\n"
                            "  source_sha256 CHAR(64) NOT NULL,\n"
                            "  registry_commit CHAR(40) NOT NULL,\n"
                            "  PRIMARY KEY (record_id),\n"
                            "  CHECK (areas_total = areas_with_pay + areas_without_pay)\n"
                            ")"
                        ),
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        (
                            "INSERT INTO ons_pay_geography_year (record_id, model_version, "
                            "geography, pay_year, areas_total, areas_with_pay, "
                            "areas_without_pay, min_area_weekly_pay_gbp, "
                            "median_area_weekly_pay_gbp, max_area_weekly_pay_gbp, "
                            "source_sha256, registry_commit) VALUES (%s, %s, %s, %s, %s, %s, "
                            "%s, %s, %s, %s, %s, %s) ON CONFLICT (record_id) DO UPDATE SET "
                            "model_version = EXCLUDED.model_version, geography = "
                            "EXCLUDED.geography, pay_year = EXCLUDED.pay_year, areas_total = "
                            "EXCLUDED.areas_total, areas_with_pay = EXCLUDED.areas_with_pay, "
                            "areas_without_pay = EXCLUDED.areas_without_pay, "
                            "min_area_weekly_pay_gbp = EXCLUDED.min_area_weekly_pay_gbp, "
                            "median_area_weekly_pay_gbp = "
                            "EXCLUDED.median_area_weekly_pay_gbp, max_area_weekly_pay_gbp = "
                            "EXCLUDED.max_area_weekly_pay_gbp, source_sha256 = "
                            "EXCLUDED.source_sha256, registry_commit = EXCLUDED.registry_commit"
                        ),
                        [
                            [
                                "0ff1b43d53ebb4a2774ab04d9a3815d5ad0a1d426018e05b1d43a2cd06baa39c",
                                1,
                                "Local Authority District",
                                2022,
                                2,
                                2,
                                0,
                                100.0,
                                150.0,
                                200.0,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "f60df7a05a9d0b4be0bda9f41a5c9e644f5ad77ccf560d0db61c58c6904d06f1",
                                1,
                                "Local Authority District",
                                2023,
                                1,
                                1,
                                0,
                                110.0,
                                110.0,
                                110.0,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "1ba04965eb7de635fa0bdf04a74df14192263a61a47274e40ac324ffb106afb7",
                                1,
                                "Local Authority District",
                                2024,
                                2,
                                1,
                                1,
                                220.5,
                                220.5,
                                220.5,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "4ff3226bdf3bb51a2d505660b85d7410ab23c2540e1ffab36e7ca4270861ac6e",
                                1,
                                "Local Authority District",
                                2025,
                                1,
                                1,
                                0,
                                130.0,
                                130.0,
                                130.0,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                            [
                                "67c18d860a3dd9b7c572ddb33601cf3d807dc23a3370ca3a8c90bebdc94e3836",
                                1,
                                "Region",
                                2023,
                                1,
                                1,
                                0,
                                500.0,
                                500.0,
                                500.0,
                                "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879",
                                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            ],
                        ],
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                ],
                "receipt": {
                    "records_applied": 5,
                    "records_sha256": (
                        "009a7587b56ff75b179bf82f06c73d665b0655fc4275e9bbc2a3ae6ccacff919"
                    ),
                    "sink": "postgresql",
                    "table": "geography_year",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "rollback_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "commit",
                    ],
                ],
                "receipt": {
                    "records_applied": 6,
                    "records_sha256": (
                        "7d0d7b9f40efdf27e9c5fbce11953b8c7893c30937e482f9e1bd0edb1284746d"
                    ),
                    "sink": "postgresql",
                    "table": "local_authority_yoy",
                    "vintage": {
                        "model_version": 1,
                        "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "source_sha256": (
                            "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                        ),
                    },
                },
            },
            "schema_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "receipt": (
                    "PublishSinkError: PostgreSQL publication failed; rollback "
                    "attempted, commit outcome may be unknown"
                ),
            },
            "upsert_fails": {
                "calls": [
                    [
                        "execute",
                        "sha256:68bc5f775b3ab75ae97c537c920c20adae689394b5f696a260be3ba075b28709",
                    ],
                    [
                        "cursor",
                    ],
                    [
                        "executemany",
                        "sha256:3ed73185b2759ea12d22a1d8b45f5271d44b877dd21b5230a294d1c6ab38c50c",
                        "sha256:8b74aed63baba9530b362de7afd341edcd32b602e90dd983c232e52cb6e35fff",
                    ],
                    [
                        "cursor.close",
                    ],
                    [
                        "rollback",
                    ],
                ],
                "receipt": (
                    "PublishSinkError: PostgreSQL publication failed; rollback "
                    "attempted, commit outcome may be unknown"
                ),
            },
        },
        "schema_sql": {
            "geography_year": (
                "CREATE TABLE IF NOT EXISTS ons_pay_geography_year (\n"
                "  record_id CHAR(64) NOT NULL,\n"
                "  model_version INTEGER NOT NULL,\n"
                "  geography TEXT NOT NULL,\n"
                "  pay_year INTEGER NOT NULL,\n"
                "  areas_total INTEGER NOT NULL,\n"
                "  areas_with_pay INTEGER NOT NULL,\n"
                "  areas_without_pay INTEGER NOT NULL,\n"
                "  min_area_weekly_pay_gbp DOUBLE PRECISION,\n"
                "  median_area_weekly_pay_gbp DOUBLE PRECISION,\n"
                "  max_area_weekly_pay_gbp DOUBLE PRECISION,\n"
                "  source_sha256 CHAR(64) NOT NULL,\n"
                "  registry_commit CHAR(40) NOT NULL,\n"
                "  PRIMARY KEY (record_id),\n"
                "  CHECK (areas_total = areas_with_pay + areas_without_pay)\n"
                ")"
            ),
            "local_authority_yoy": (
                "CREATE TABLE IF NOT EXISTS ons_pay_local_authority_yoy (\n"
                "  record_id CHAR(64) NOT NULL,\n"
                "  model_version INTEGER NOT NULL,\n"
                "  area_code TEXT NOT NULL,\n"
                "  area_name TEXT NOT NULL,\n"
                "  reference_date DATE NOT NULL,\n"
                "  pay_year INTEGER NOT NULL,\n"
                "  weekly_pay_gbp DOUBLE PRECISION,\n"
                "  status_code TEXT,\n"
                "  previous_year INTEGER,\n"
                "  previous_weekly_pay_gbp DOUBLE PRECISION,\n"
                "  yoy_nominal_pct DOUBLE PRECISION,\n"
                "  source_sha256 CHAR(64) NOT NULL,\n"
                "  registry_commit CHAR(40) NOT NULL,\n"
                "  PRIMARY KEY (record_id)\n"
                ")"
            ),
        },
        "service_tables": {
            "public.ons_pay_geography_year": [
                [
                    "record_id",
                    "CHAR(64)",
                    False,
                ],
                [
                    "model_version",
                    "INTEGER",
                    False,
                ],
                [
                    "geography",
                    "TEXT",
                    False,
                ],
                [
                    "pay_year",
                    "INTEGER",
                    False,
                ],
                [
                    "areas_total",
                    "INTEGER",
                    False,
                ],
                [
                    "areas_with_pay",
                    "INTEGER",
                    False,
                ],
                [
                    "areas_without_pay",
                    "INTEGER",
                    False,
                ],
                [
                    "min_area_weekly_pay_gbp",
                    "DOUBLE PRECISION",
                    True,
                ],
                [
                    "median_area_weekly_pay_gbp",
                    "DOUBLE PRECISION",
                    True,
                ],
                [
                    "max_area_weekly_pay_gbp",
                    "DOUBLE PRECISION",
                    True,
                ],
                [
                    "source_sha256",
                    "CHAR(64)",
                    False,
                ],
                [
                    "registry_commit",
                    "CHAR(40)",
                    False,
                ],
            ],
            "public.ons_pay_local_authority_yoy": [
                [
                    "record_id",
                    "CHAR(64)",
                    False,
                ],
                [
                    "model_version",
                    "INTEGER",
                    False,
                ],
                [
                    "area_code",
                    "TEXT",
                    False,
                ],
                [
                    "area_name",
                    "TEXT",
                    False,
                ],
                [
                    "reference_date",
                    "DATE",
                    False,
                ],
                [
                    "pay_year",
                    "INTEGER",
                    False,
                ],
                [
                    "weekly_pay_gbp",
                    "DOUBLE PRECISION",
                    True,
                ],
                [
                    "status_code",
                    "TEXT",
                    True,
                ],
                [
                    "previous_year",
                    "INTEGER",
                    True,
                ],
                [
                    "previous_weekly_pay_gbp",
                    "DOUBLE PRECISION",
                    True,
                ],
                [
                    "yoy_nominal_pct",
                    "DOUBLE PRECISION",
                    True,
                ],
                [
                    "source_sha256",
                    "CHAR(64)",
                    False,
                ],
                [
                    "registry_commit",
                    "CHAR(40)",
                    False,
                ],
            ],
        },
        "unknown_table": {
            "schema_sql": "PublishPlanError: unsupported Gold table",
            "upsert_sql": "PublishPlanError: unsupported Gold table",
        },
        "upsert_sql": {
            "geography_year": (
                "INSERT INTO ons_pay_geography_year (record_id, model_version, "
                "geography, pay_year, areas_total, areas_with_pay, "
                "areas_without_pay, min_area_weekly_pay_gbp, "
                "median_area_weekly_pay_gbp, max_area_weekly_pay_gbp, "
                "source_sha256, registry_commit) VALUES (%s, %s, %s, %s, %s, %s, "
                "%s, %s, %s, %s, %s, %s) ON CONFLICT (record_id) DO UPDATE SET "
                "model_version = EXCLUDED.model_version, geography = "
                "EXCLUDED.geography, pay_year = EXCLUDED.pay_year, areas_total = "
                "EXCLUDED.areas_total, areas_with_pay = EXCLUDED.areas_with_pay, "
                "areas_without_pay = EXCLUDED.areas_without_pay, "
                "min_area_weekly_pay_gbp = EXCLUDED.min_area_weekly_pay_gbp, "
                "median_area_weekly_pay_gbp = "
                "EXCLUDED.median_area_weekly_pay_gbp, max_area_weekly_pay_gbp = "
                "EXCLUDED.max_area_weekly_pay_gbp, source_sha256 = "
                "EXCLUDED.source_sha256, registry_commit = EXCLUDED.registry_commit"
            ),
            "local_authority_yoy": (
                "INSERT INTO ons_pay_local_authority_yoy (record_id, "
                "model_version, area_code, area_name, reference_date, pay_year, "
                "weekly_pay_gbp, status_code, previous_year, "
                "previous_weekly_pay_gbp, yoy_nominal_pct, source_sha256, "
                "registry_commit) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, "
                "%s, %s, %s, %s) ON CONFLICT (record_id) DO UPDATE SET "
                "model_version = EXCLUDED.model_version, area_code = "
                "EXCLUDED.area_code, area_name = EXCLUDED.area_name, "
                "reference_date = EXCLUDED.reference_date, pay_year = "
                "EXCLUDED.pay_year, weekly_pay_gbp = EXCLUDED.weekly_pay_gbp, "
                "status_code = EXCLUDED.status_code, previous_year = "
                "EXCLUDED.previous_year, previous_weekly_pay_gbp = "
                "EXCLUDED.previous_weekly_pay_gbp, yoy_nominal_pct = "
                "EXCLUDED.yoy_nominal_pct, source_sha256 = "
                "EXCLUDED.source_sha256, registry_commit = EXCLUDED.registry_commit"
            ),
        },
    },
    "status": {
        "prometheus": {
            "accepted_target": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id="example-target"'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644800.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796558520.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} 86280.0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 1',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 0',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    ('dpl_ons_pay_publication_reason{<labels>,reason="latest_attempt_accepted"} 1'),
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 1',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
            "ambiguous": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 0",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644800.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 2",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 1',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    (
                        'dpl_ons_pay_publication_reason{<labels>,reason="ambiguous_latest'
                        '_attempt"} 1'
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 2',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 1',
                    "",
                ],
            },
            "future": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 0",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644800.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796648400.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} -3600.0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 1',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    'dpl_ons_pay_publication_reason{<labels>,reason="future_timestamp"} 1',
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 2',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
            "huge_age_limit": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644800.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796558460.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} 86340.0",
                    (
                        "# HELP dpl_ons_pay_publication_max_age_seconds Configured "
                        "maximum accepted attempt age in seconds, when set."
                    ),
                    "# TYPE dpl_ons_pay_publication_max_age_seconds gauge",
                    "dpl_ons_pay_publication_max_age_seconds{<labels>} +Inf",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 1',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 0',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    ('dpl_ons_pay_publication_reason{<labels>,reason="latest_attempt_accepted"} 1'),
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 1',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
            "no_attempts": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 0",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644800.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 1',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    'dpl_ons_pay_publication_reason{<labels>,reason="no_attempts"} 1',
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
            "stale": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 0",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644800.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796558460.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} 86340.0",
                    (
                        "# HELP dpl_ons_pay_publication_max_age_seconds Configured "
                        "maximum accepted attempt age in seconds, when set."
                    ),
                    "# TYPE dpl_ons_pay_publication_max_age_seconds gauge",
                    "dpl_ons_pay_publication_max_age_seconds{<labels>} 3600.0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 1',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 0',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    'dpl_ons_pay_publication_reason{<labels>,reason="stale"} 1',
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 1',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
        },
        "refusals": {
            "age_0": "PublicationStatusError: Maximum age must be positive finite hours.",
            "age_infinite": "PublicationStatusError: Maximum age must be positive finite hours.",
            "age_nan": "PublicationStatusError: Maximum age must be positive finite hours.",
            "age_negative": "PublicationStatusError: Maximum age must be positive finite hours.",
            "age_overflow": "PublicationStatusError: Maximum age must be positive finite hours.",
            "age_text": "PublicationStatusError: Maximum age must be positive finite hours.",
            "age_true": "PublicationStatusError: Maximum age must be positive finite hours.",
            "bad_target": "PublicationStatusError: Invalid publication selection.",
            "bad_vintage": "PublicationStatusError: Invalid publication selection.",
            "corrupt_archive": (
                "PublicationEvidenceError: unknown archive entry or archive limit exceeded"
            ),
            "naive_time": "PublicationStatusError: Reference time must be timezone-aware.",
            "time_text": "PublicationStatusError: Reference time must be timezone-aware.",
            "unknown_sink": "PublicationStatusError: Invalid publication selection.",
        },
        "reports": {
            "accepted": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.983333333333334,
                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                    "ended_at_utc": "2026-12-06T12:01:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": 24.0,
                "operation": "publication_status",
                "reason": "latest_attempt_accepted",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "ok",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "accepted_target": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.966666666666665,
                    "attempt_id": "00000000-0000-0000-0000-000000000002",
                    "ended_at_utc": "2026-12-06T12:02:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "ed385ee4dac2a56a91b0c7e011e0d5a8c148ef9f85249ffa7dc7ed7cd7f7c638"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "latest_attempt_accepted",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "ok",
                "table": "local_authority_yoy",
                "target_id": "example-target",
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "ambiguous": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 2,
                    "failed": 1,
                    "rejected": 0,
                },
                "latest_attempt": None,
                "latest_attempt_count": 2,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "ambiguous_latest_attempt",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "unavailable",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "future": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 2,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": -1.0,
                    "attempt_id": "00000000-0000-0000-0000-000000000006",
                    "ended_at_utc": "2026-12-07T13:00:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "7fae52f3062175dd5b0e57ed88a448d23da8162f84dd3d11fa870ba0018b6fe6"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "future_timestamp",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "unavailable",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "huge_age_limit": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.983333333333334,
                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                    "ended_at_utc": "2026-12-06T12:01:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": 1e308,
                "operation": "publication_status",
                "reason": "latest_attempt_accepted",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "ok",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "integer_age_limit": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.983333333333334,
                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                    "ended_at_utc": "2026-12-06T12:01:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": 48.0,
                "operation": "publication_status",
                "reason": "latest_attempt_accepted",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "ok",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "latest_failed": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 1,
                    "rejected": 1,
                },
                "latest_attempt": {
                    "age_hours": 23.933333333333334,
                    "attempt_id": "00000000-0000-0000-0000-000000000004",
                    "ended_at_utc": "2026-12-06T12:04:00+00:00",
                    "failure_code": "database_error",
                    "outcome": "failed",
                    "record_sha256": (
                        "03d59da2bfcb5a79439bbdd9d6981a1d8dec8a55d534899fb7b19a60b27fd3dc"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": 24.0,
                "operation": "publication_status",
                "reason": "latest_attempt_failed",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "alert",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "latest_rejected": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 1,
                },
                "latest_attempt": {
                    "age_hours": 23.95,
                    "attempt_id": "00000000-0000-0000-0000-000000000003",
                    "ended_at_utc": "2026-12-06T12:03:00+00:00",
                    "failure_code": "acceptance_rejected",
                    "outcome": "rejected",
                    "record_sha256": (
                        "cbb3dc4267d76ce727ea6e3319bd507d71a7adc101d2ffec7c89c3821e5d3ed7"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "latest_attempt_rejected",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "alert",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "missing_archive": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 0,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": None,
                "latest_attempt_count": 0,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "no_attempts",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "unavailable",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "no_attempts": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 0,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": None,
                "latest_attempt_count": 0,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "no_attempts",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "unavailable",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "other_table": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 0,
                    "failed": 1,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.883333333333333,
                    "attempt_id": "00000000-0000-0000-0000-000000000007",
                    "ended_at_utc": "2026-12-06T12:07:00+00:00",
                    "failure_code": "database_error",
                    "outcome": "failed",
                    "record_sha256": (
                        "2aa861e55a6a4db9eda5bf8c891bbac75d8e931f88bb35a644fda84a765134fd"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "latest_attempt_failed",
                "schema_version": 1,
                "sink": "mongodb",
                "status": "alert",
                "table": "geography_year",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "other_time_zone": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.983333333333334,
                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                    "ended_at_utc": "2026-12-06T12:01:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": None,
                "operation": "publication_status",
                "reason": "latest_attempt_accepted",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "ok",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
            "stale": {
                "checked_at_utc": "2026-12-07T12:00:00+00:00",
                "counts": {
                    "accepted": 1,
                    "failed": 0,
                    "rejected": 0,
                },
                "latest_attempt": {
                    "age_hours": 23.983333333333334,
                    "attempt_id": "00000000-0000-0000-0000-000000000001",
                    "ended_at_utc": "2026-12-06T12:01:00+00:00",
                    "failure_code": None,
                    "outcome": "accepted",
                    "record_sha256": (
                        "15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02"
                    ),
                },
                "latest_attempt_count": 1,
                "max_age_hours": 1.0,
                "operation": "publication_status",
                "reason": "stale",
                "schema_version": 1,
                "sink": "postgresql",
                "status": "alert",
                "table": "local_authority_yoy",
                "target_id": None,
                "vintage": {
                    "model_version": 1,
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source_sha256": (
                        "e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"
                    ),
                },
            },
        },
    },
    "status_cli": {
        "json": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "publication_status",\n'
                '  "checked_at_utc": "2026-12-07T12:00:21+00:00",\n'
                '  "status": "ok",\n'
                '  "reason": "latest_attempt_accepted",\n'
                '  "sink": "postgresql",\n'
                '  "table": "local_authority_yoy",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": null,\n'
                '  "max_age_hours": null,\n'
                '  "counts": {\n'
                '    "accepted": 1,\n'
                '    "rejected": 0,\n'
                '    "failed": 0\n'
                "  },\n"
                '  "latest_attempt_count": 1,\n'
                '  "latest_attempt": {\n'
                '    "attempt_id": "00000000-0000-0000-0000-000000000001",\n'
                '    "record_sha256": '
                '"15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02",\n'
                '    "outcome": "accepted",\n'
                '    "ended_at_utc": "2026-12-06T12:01:00+00:00",\n'
                '    "age_hours": 23.989166666666666,\n'
                '    "failure_code": null\n'
                "  }\n"
                "}\n"
            ),
        },
        "json_fresh": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "publication_status",\n'
                '  "checked_at_utc": "2026-12-07T12:00:22+00:00",\n'
                '  "status": "ok",\n'
                '  "reason": "latest_attempt_accepted",\n'
                '  "sink": "postgresql",\n'
                '  "table": "local_authority_yoy",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": null,\n'
                '  "max_age_hours": 48.0,\n'
                '  "counts": {\n'
                '    "accepted": 1,\n'
                '    "rejected": 0,\n'
                '    "failed": 0\n'
                "  },\n"
                '  "latest_attempt_count": 1,\n'
                '  "latest_attempt": {\n'
                '    "attempt_id": "00000000-0000-0000-0000-000000000001",\n'
                '    "record_sha256": '
                '"15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02",\n'
                '    "outcome": "accepted",\n'
                '    "ended_at_utc": "2026-12-06T12:01:00+00:00",\n'
                '    "age_hours": 23.989444444444445,\n'
                '    "failure_code": null\n'
                "  }\n"
                "}\n"
            ),
        },
        "json_stale": {
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "publication_status",\n'
                '  "checked_at_utc": "2026-12-07T12:00:23+00:00",\n'
                '  "status": "alert",\n'
                '  "reason": "stale",\n'
                '  "sink": "postgresql",\n'
                '  "table": "local_authority_yoy",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": null,\n'
                '  "max_age_hours": 0.5,\n'
                '  "counts": {\n'
                '    "accepted": 1,\n'
                '    "rejected": 0,\n'
                '    "failed": 0\n'
                "  },\n"
                '  "latest_attempt_count": 1,\n'
                '  "latest_attempt": {\n'
                '    "attempt_id": "00000000-0000-0000-0000-000000000001",\n'
                '    "record_sha256": '
                '"15dadd48d86db015f6fe38541660fdb668b5dd42464073977d3253488b7a3f02",\n'
                '    "outcome": "accepted",\n'
                '    "ended_at_utc": "2026-12-06T12:01:00+00:00",\n'
                '    "age_hours": 23.989722222222223,\n'
                '    "failure_code": null\n'
                "  }\n"
                "}\n"
            ),
        },
        "no_attempts": {
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "publication_status",\n'
                '  "checked_at_utc": "2026-12-07T12:00:28+00:00",\n'
                '  "status": "unavailable",\n'
                '  "reason": "no_attempts",\n'
                '  "sink": "postgresql",\n'
                '  "table": "local_authority_yoy",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": null,\n'
                '  "max_age_hours": null,\n'
                '  "counts": {\n'
                '    "accepted": 0,\n'
                '    "rejected": 0,\n'
                '    "failed": 0\n'
                "  },\n"
                '  "latest_attempt_count": 0,\n'
                '  "latest_attempt": null\n'
                "}\n"
            ),
        },
        "prometheus": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644824.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796558460.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} 86364.0",
                    (
                        "# HELP dpl_ons_pay_publication_max_age_seconds Configured "
                        "maximum accepted attempt age in seconds, when set."
                    ),
                    "# TYPE dpl_ons_pay_publication_max_age_seconds gauge",
                    "dpl_ons_pay_publication_max_age_seconds{<labels>} 172800.0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 1',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 0',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    ('dpl_ons_pay_publication_reason{<labels>,reason="latest_attempt_accepted"} 1'),
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 1',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
        },
        "refusals": {
            "abbreviated_flag": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                    "missing arguments; use data-platform-lab "
                    'ons-pay-publication-status --help."}}\n'
                ),
            },
            "age_0": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Maximum age '
                    'must be positive finite hours."}}\n'
                ),
            },
            "age_nan": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Maximum age '
                    'must be positive finite hours."}}\n'
                ),
            },
            "age_text": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                    "missing arguments; use data-platform-lab "
                    'ons-pay-publication-status --help."}}\n'
                ),
            },
            "bad_sha256": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid '
                    'publication selection."}}\n'
                ),
            },
            "bad_target": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid '
                    'publication selection."}}\n'
                ),
            },
            "corrupt_archive": {
                "status": 5,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "evidence_error", "message": "Cannot inspect '
                    'valid publication evidence."}}\n'
                ),
            },
            "textfile_name": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "textfile_error", "message": "Cannot publish '
                    'publication status metrics."}}\n'
                ),
            },
            "textfile_parent": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "textfile_error", "message": "Cannot publish '
                    'publication status metrics."}}\n'
                ),
            },
            "textfile_without_prometheus": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "--textfile '
                    'requires --format prometheus."}}\n'
                ),
            },
            "unknown_format": {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                    "missing arguments; use data-platform-lab "
                    'ons-pay-publication-status --help."}}\n'
                ),
            },
        },
        "rejected_target": {
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "publication_status",\n'
                '  "checked_at_utc": "2026-12-07T12:00:26+00:00",\n'
                '  "status": "alert",\n'
                '  "reason": "latest_attempt_rejected",\n'
                '  "sink": "postgresql",\n'
                '  "table": "local_authority_yoy",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
                '    "source_sha256": '
                '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                "  },\n"
                '  "target_id": "example-target",\n'
                '  "max_age_hours": null,\n'
                '  "counts": {\n'
                '    "accepted": 0,\n'
                '    "rejected": 1,\n'
                '    "failed": 0\n'
                "  },\n"
                '  "latest_attempt_count": 1,\n'
                '  "latest_attempt": {\n'
                '    "attempt_id": "00000000-0000-0000-0000-000000000002",\n'
                '    "record_sha256": '
                '"83066e20a320d8bded7cbbf3aad90fc4b901a11b94247c9d860a9a232c7264bd",\n'
                '    "outcome": "rejected",\n'
                '    "ended_at_utc": "2026-12-06T12:02:00+00:00",\n'
                '    "age_hours": 23.97388888888889,\n'
                '    "failure_code": "acceptance_rejected"\n'
                "  }\n"
                "}\n"
            ),
        },
        "rejected_target_prometheus": {
            "status": 1,
            "stderr": "",
            "stdout": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id="example-target"'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 0",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644827.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796558520.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} 86307.0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 1',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 0',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    ('dpl_ons_pay_publication_reason{<labels>,reason="latest_attempt_rejected"} 1'),
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 1',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
        },
        "textfile": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "labels": (
                    'model_version="1",registry_commit="aaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                    'aaaaaaaaaaa",source_sha256="e35cd19acb267c9b9d941a567da1742efdf4'
                    '394b1dde0778bc9fc5523057a879",sink="postgresql",table="local_aut'
                    'hority_yoy",target_id=""'
                ),
                "lines": [
                    (
                        "# HELP dpl_ons_pay_publication_healthy Latest archived outcome "
                        "passes the configured checks (1=yes)."
                    ),
                    "# TYPE dpl_ons_pay_publication_healthy gauge",
                    "dpl_ons_pay_publication_healthy{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_checked_at_seconds UTC Unix time "
                        "of the completed archive status check."
                    ),
                    "# TYPE dpl_ons_pay_publication_checked_at_seconds gauge",
                    "dpl_ons_pay_publication_checked_at_seconds{<labels>} 1796644825.0",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempts Number of "
                        "selected attempts sharing the latest end time."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempts gauge",
                    "dpl_ons_pay_publication_latest_attempts{<labels>} 1",
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_ended_at_seconds "
                        "UTC Unix end time of the unique latest selected attempt, when known."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_ended_at_seconds gauge",
                    (
                        "dpl_ons_pay_publication_latest_attempt_ended_at_seconds{<labels>"
                        "} 1796558460.0"
                    ),
                    (
                        "# HELP dpl_ons_pay_publication_latest_attempt_age_seconds "
                        "Seconds since the unique latest attempt ended; negative means "
                        "future-dated."
                    ),
                    "# TYPE dpl_ons_pay_publication_latest_attempt_age_seconds gauge",
                    "dpl_ons_pay_publication_latest_attempt_age_seconds{<labels>} 86365.0",
                    (
                        "# HELP dpl_ons_pay_publication_status Current archive status "
                        "(1=selected, 0=other state)."
                    ),
                    "# TYPE dpl_ons_pay_publication_status gauge",
                    'dpl_ons_pay_publication_status{<labels>,state="ok"} 1',
                    'dpl_ons_pay_publication_status{<labels>,state="alert"} 0',
                    'dpl_ons_pay_publication_status{<labels>,state="unavailable"} 0',
                    (
                        "# HELP dpl_ons_pay_publication_reason Reason for the current "
                        "archive status (1=selected)."
                    ),
                    "# TYPE dpl_ons_pay_publication_reason gauge",
                    ('dpl_ons_pay_publication_reason{<labels>,reason="latest_attempt_accepted"} 1'),
                    (
                        "# HELP dpl_ons_pay_publication_attempts Number of selected "
                        "archived attempts by outcome."
                    ),
                    "# TYPE dpl_ons_pay_publication_attempts gauge",
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="accepted"} 1',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="rejected"} 0',
                    'dpl_ons_pay_publication_attempts{<labels>,outcome="failed"} 0',
                    "",
                ],
            },
        },
        "textfile_entries": [
            "publication.prom",
        ],
        "textfile_is_stdout": True,
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    modules = SimpleNamespace(
        curation=curation,
        catalog=catalog,
        publish_plan=publish_plan,
        publish_plan_cli=publish_plan_cli,
        publish_sinks=publish_sinks,
        publish_reconcile=publish_reconcile,
        publish_gate=publish_gate,
        publish_evidence=publish_evidence,
        publish_evidence_cli=publish_evidence_cli,
        publish_cli=publish_cli,
        publication_status=publication_status,
        publication_status_cli=publication_status_cli,
        LocalBlobStore=LocalBlobStore,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
