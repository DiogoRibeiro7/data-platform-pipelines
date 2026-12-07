"""Byte-equality with data-platform-lab for the P6-4 modules: ONS refresh, transformation and
monitoring.

Saved refresh jobs are identified by the SHA-256 of their bytes, which audits, job-status reports
and load verification repeat; curated Parquet lives at paths built from the model version,
registry commit and source SHA-256; and the curation, refresh, load and transformation audits,
the job-status, load-verification and monitor reports and the Prometheus textfile are read by the
lab's tools and by people. None of them may change when the lab starts importing these modules
from here, and the packaged SQL, which changes package, must keep its bytes. Every expected value
below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export,
with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1, on Python 3.13), and frozen here. The
scenario code is shared: it is the code that ran against the lab. Clocks and run identifiers are
fixed, HTTP and S3 are recording stand-ins, Git checkouts are built with fixed commits, and every
input is a neutral example. Paths under the scratch directory, and the digests of files that
hold such paths, are given neutral names, since they differ per run and per platform.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import re
import subprocess
import uuid
from collections.abc import Callable, Iterator
from dataclasses import fields, is_dataclass
from datetime import UTC, date, datetime, tzinfo
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple, Self

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_connectors.object_storage.selection import S3Storage

from data_platform_pipelines.ons_pay import (
    catalog,
    curation,
    curation_cli,
    job_preparation,
    refresh,
    refresh_cli,
    refresh_job,
    transform,
    transform_cli,
)
from data_platform_pipelines.ons_pay.monitoring import (
    batch_audit,
    job_status,
    job_status_cli,
    load_verification,
    load_verification_cli,
    monitor,
    monitor_cli,
    transform_audits,
)
from data_platform_pipelines.registry import fetch as registry_fetch
from data_platform_pipelines.registry import handoff as registry_handoff

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# curation/ons_pay.py, curation/ons_pay_cli.py, serving/catalog.py, orchestration/ons_pay_refresh,
# _refresh_job, _job_preparation, _refresh_cli, _transform and _transform_cli, and
# observability/ons_pay_batch_audit, _transform_audits, _monitor, _monitor_cli, _job_status,
# _job_status_cli, _load_verification and _load_verification_cli at SOURCE_COMMIT. ``scenarios``
# takes ``modules``, the modules it drives in the roles the lab's play (``curation``,
# ``curation_cli``, ``catalog``, ``refresh``, ``refresh_job``, ``job_preparation``,
# ``refresh_cli``, ``transform``, ``transform_cli``, ``batch_audit``, ``transform_audits``,
# ``monitor``, ``monitor_cli``, ``job_status``, ``job_status_cli``, ``load_verification`` and
# ``load_verification_cli``, the registry ``handoff`` and ``fetch`` modules they call, and the
# ``LocalBlobStore``, ``S3BlobStore`` and ``S3Storage`` classes), and an empty scratch directory.

REGISTRY = "DiogoRibeiro7/data"
"""The public registry the ONS modules accept: its name is hashed into curation receipts."""
DATASET = "ons-gross-median-weekly-pay"
SOURCE_PATH = f"datasets/{DATASET}/raw/gross-median-weekly-pay.csv"
SQL_FILES = (
    "ons_pay_geography_year.sql",
    "ons_pay_local_authority_yoy.sql",
    "ons_pay_quality.sql",
    "ons_pay_silver.sql",
)
COMMIT_TIME = 1767225600
"""2026-01-01T00:00:00Z: the author and committer time of every fixture commit."""
AS_OF = date(2026, 12, 7)
START = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
"""The fixed clock's origin; its first reading is one second later."""
HEADER = (
    "areacd,areanm,geography,indicator,period,observation,measure,unit,lci_95,uci_95,status,notes\n"
)
PAY = "Gross median weekly pay"
FIRST_CSV = (
    HEADER
    + f"A001,Area A,Local Authority District,{PAY},2022-04-01,100,Pounds,£,90,110,,\n"
    + f"A001,Area A,Local Authority District,{PAY},2023-04-01,110,Pounds,£,100,120,,\n"
    + f"A001,Area A,Local Authority District,{PAY},2024-04-01,,Pounds,£,,,x,\n"
    + f"A001,Area A,Local Authority District,{PAY},2025-04-01,130,Pounds,£,120,140,,\n"
    + f"B001,Area B,Local Authority District,{PAY},2022-04-01,200,Pounds,£,,,,\n"
    + f"B001,Area B,Local Authority District,{PAY},2024-04-01,220,Pounds,£,,,,\n"
    + f"R001,Region A,Region,{PAY},2023-04-01,500,Pounds,£,,,,\n"
)
SECOND_CSV = FIRST_CSV.replace("2024-04-01,220,", "2024-04-01,225.5,") + (
    f"B001,Area B,Local Authority District,{PAY},2025-04-01,231,Pounds,£,,,,\n"
)
BROKEN_CSV = FIRST_CSV.replace("observation", "value", 1)
"""A CSV whose header the curation refuses after ingestion has stored it."""


def _digest(data: str | bytes) -> str:
    return hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data).hexdigest()


class _Clock(datetime):
    """Stands in for ``datetime`` in the modules under test: each reading is one second on."""

    ticks = 0

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        _Clock.ticks += 1
        return cls.fromtimestamp(START.timestamp() + _Clock.ticks, UTC)


CHECKED = _Clock(2026, 12, 7, 13, 0, 0, tzinfo=UTC)
"""When reports are checked: an hour after the clock starts, later than every run here."""


class _Ticks:
    """Stands in for ``time``: a monotonic clock that reads, and moves on, the fixed clock, so
    that a run's elapsed time spans the timestamps of what it wrote, as on a real host."""

    @staticmethod
    def perf_counter() -> float:
        _Clock.ticks += 1
        return float(_Clock.ticks)


class _Ids:
    """Stands in for ``uuid4``: run identifiers 1, 2, 3 and so on."""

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
    """Fixed clocks and run identifiers in every module that reads them, from their start."""
    _Clock.ticks = _Ids.calls = 0
    with contextlib.ExitStack() as stack:
        for module in (
            modules.curation,
            modules.refresh,
            modules.transform,
            modules.handoff,
            modules.monitor,
            modules.job_status,
            modules.load_verification,
        ):
            stack.enter_context(_patched(module, datetime=_Clock))
        for module in (modules.curation, modules.refresh, modules.transform, modules.handoff):
            stack.enter_context(_patched(module, uuid4=_Ids.uuid4))
        for module in (modules.refresh, modules.transform):
            stack.enter_context(_patched(module, time=_Ticks))
        yield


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
    """Gives what depends on the run neutral names: the scratch directory, and file digests.

    Paths become ``<scratch>/...`` with ``/`` separators, and ``file:`` URIs
    ``file:///<scratch>/...``. A SHA-256 that is the digest of a file in an indexed directory
    becomes ``<sha256 of PATH>``, naming the file it was first seen as: such files hold paths, or
    are JSON that Windows writes with CRLF line ends, so their digests differ per run and per
    platform, but which file each digest names does not. Other digests are kept.
    """

    def __init__(self, scratch: Path) -> None:
        self.scratch = scratch
        root = scratch.resolve()
        texts = {str(root), str(scratch), root.as_posix(), scratch.as_posix()}
        self.prefixes = [(root.as_uri(), "file:///<scratch>")]
        self.prefixes += [(text, "<scratch>") for text in sorted(texts, key=len, reverse=True)]
        self.names: dict[str, str] = {}

    def index(self, directory: Path) -> None:
        """Name the digest of every file under ``directory`` after the file."""
        if not directory.exists():
            return
        for path in sorted(directory.rglob("*"), key=lambda item: item.as_posix()):
            if path.is_file():
                name = f"<sha256 of {path.relative_to(self.scratch).as_posix()}>"
                self.names.setdefault(_digest(path.read_bytes()), name)

    def paths(self, text: str) -> str:
        for prefix, name in self.prefixes:
            text = text.replace(json.dumps(prefix)[1:-1], name).replace(prefix, name)
        return re.sub(
            r"<scratch>[^\"\s]*",
            lambda match: match.group().replace("\\\\", "/").replace("\\", "/"),
            text,
        )

    def text(self, text: str) -> str:
        """JSON (or other) text with LF line ends, neutral paths and digests of files named."""
        return re.sub(
            r"\"([0-9a-f]{64})\"",
            lambda match: json.dumps(self.names.get(match[1], match[1])),
            self.paths(text.replace("\r\n", "\n")),
        )

    def value(self, value: Any) -> Any:
        value = _plain(value)
        if isinstance(value, dict):
            return {key: self.value(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.value(item) for item in value]
        if isinstance(value, str):
            return self.names.get(value) or self.paths(value)
        return value

    def document(self, path: Path) -> str:
        return self.text(path.read_bytes().decode("utf-8"))


def _outcome(function: Callable[[], Any]) -> str:
    """``ok``, or the class and message of what ``function()`` raised."""
    try:
        function()
    except SystemExit as stop:
        return f"SystemExit: {stop.code}"
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return "ok"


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
        "stderr": neutral.paths(lines[-1]) if lines else "",
    }


def _layout(directory: Path) -> list[str]:
    """Every file and directory under ``directory`` but Git's own, as relative POSIX paths."""
    return sorted(
        path.relative_to(directory).as_posix() + ("/" if path.is_dir() else "")
        for path in directory.rglob("*")
        if ".git" not in path.relative_to(directory).parts
    )


def _table(path: Path) -> dict[str, Any]:
    """A Parquet file's columns and every row, as JSON, in a fixed order."""
    import duckdb

    connection = duckdb.connect(":memory:")
    try:
        columns = connection.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)])
        names = [f"{column[0]} {column[1]}" for column in columns.fetchall()]
        rows = connection.execute("SELECT * FROM read_parquet(?) ORDER BY ALL", [str(path)])
        return {
            "columns": names,
            "rows": [json.dumps(_plain(row), ensure_ascii=False) for row in rows.fetchall()],
        }
    finally:
        connection.close()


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


class _Source(NamedTuple):
    manifest: Path
    root: Path
    commit: str
    sha256: str
    payload: bytes
    uri: str


def _source(scratch: Path, name: str, csv_text: str, retrieved_at: str) -> _Source:
    """A pinned checkout of one ONS pay CSV and its registry handoff."""
    payload = csv_text.encode("utf-8-sig")
    root = scratch / f"registry-{name}"
    commit = _checkout(root, {SOURCE_PATH: payload}, f"Example ONS pay, {name}")
    sha = _digest(payload)
    uri = f"https://raw.githubusercontent.com/{REGISTRY}/{commit}/{SOURCE_PATH}"
    manifest = {
        "manifest_version": 1,
        "dataset_id": DATASET,
        "title": "Example gross median weekly pay",
        "lifecycle_status": "active",
        "registry": {"repository": REGISTRY, "commit": commit},
        "source": {
            "publisher": "Example publisher",
            "url": "https://example.org/weekly-pay",
            "snapshot": f"example-{name}",
            "retrieved_at": retrieved_at,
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
                "source_uri": uri,
                "sha256": sha,
                "role": "raw",
                "format": "csv",
                "storage_key": f"canonical/{DATASET}/{sha}/raw/gross-median-weekly-pay.csv",
                "size_bytes": len(payload),
            }
        ],
    }
    path = scratch / f"handoff-{name}.json"
    path.write_bytes(json.dumps(manifest, indent=2).encode("utf-8"))
    return _Source(path, root, commit, sha, payload, uri)


def _options(modules: Any, commit: str, **changes: Any) -> Any:
    settings: dict[str, Any] = {
        "repository": REGISTRY,
        "commit": commit,
        "dataset_id": DATASET,
        "timeout_seconds": 12.5,
        "max_attempts": 3,
        "retry_delay_seconds": 2,
        "max_object_bytes": 4096,
        "max_total_bytes": 8192,
        "reuse_verified": True,
    }
    return modules.fetch.RegistryFetchOptions(**(settings | changes))


def _save_job(modules: Any, **arguments: Any) -> Any:
    """Prepare and save a job as of ``AS_OF``, and load it back."""
    prepared = modules.job_preparation.prepare_refresh_job(as_of=AS_OF, **arguments)
    modules.job_preparation.save_refresh_job(prepared)
    return modules.refresh_job.load_refresh_job(prepared.path)


class _Response(io.BytesIO):
    """An HTTP response stand-in for one object."""

    def __init__(self, url: str, payload: bytes) -> None:
        super().__init__(payload)
        self.url = url
        self.status = 200
        self.headers = {"Content-Length": str(len(payload))}

    def geturl(self) -> str:
        return self.url


class _Opener:
    """Serves fixed payloads per URL and records every request."""

    def __init__(self, payloads: dict[str, bytes]) -> None:
        self.payloads = payloads
        self.requests: list[Any] = []

    def open(self, request: Any, timeout: float) -> Any:
        self.requests.append(
            [request.full_url, request.get_method(), sorted(request.header_items()), timeout]
        )
        return _Response(request.full_url, self.payloads[request.full_url])


class _MissingObject(Exception):
    def __init__(self) -> None:
        super().__init__("NoSuchKey")
        self.response = {"Error": {"Code": "NoSuchKey"}}


class _MemoryS3:
    """An S3 client stand-in that keeps objects in memory and records every call."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.calls: list[str] = []

    def _payload(self, operation: str, kwargs: dict[str, Any]) -> bytes:
        self.calls.append(f"{operation} {kwargs['Bucket']} {kwargs['Key']}")
        if kwargs["Key"] not in self.objects:
            raise _MissingObject
        return self.objects[kwargs["Key"]]

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        return {"ContentLength": len(self._payload("head", kwargs))}

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        payload = self._payload("get", kwargs)
        return {"Body": io.BytesIO(payload), "ContentLength": len(payload)}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(f"put {kwargs['Bucket']} {kwargs['Key']}")
        self.objects[kwargs["Key"]] = kwargs["Body"]
        return {}

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(f"list {kwargs['Bucket']}")
        return {}


class _Greedy(io.BytesIO):
    """A body that answers every read with one byte more than it was asked for."""

    def read(self, size: int | None = -1) -> bytes:
        return b"x" * ((size or 0) + 1)


def sql_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The packaged SQL the curation runs, and the file and stream digests checks compare."""
    payload = bytes(range(256)) * 9000
    path = scratch / "payload.bin"
    path.write_bytes(payload)
    verification = modules.load_verification

    def hashed(body: Any, expected: bytes, stored: int | None) -> dict[str, Any]:
        source = SimpleNamespace(size_bytes=len(expected), source_sha256=_digest(expected))
        check = verification._ReadCheck(stored_size=stored)
        outcome = _outcome(
            lambda: verification._hash_stream(body, SimpleNamespace(source=source), check)
        )
        return {"outcome": outcome, **_plain(check)}

    return {
        "sql": {name: _digest(modules.curation._sql(name)) for name in SQL_FILES},
        "curation_sha256_file": modules.curation._sha256_file(path),
        "catalog_sha256": modules.catalog._sha256(path),
        "catalog_sha256_missing": _outcome(lambda: modules.catalog._sha256(scratch / "missing")),
        "hash_stream": {
            "verified": hashed(io.BytesIO(payload), payload, len(payload)),
            "empty": hashed(io.BytesIO(b""), b"", 0),
            "checksum_mismatch": hashed(io.BytesIO(payload[:-1] + b"#"), payload, len(payload)),
            "longer_body": hashed(io.BytesIO(payload + b"#"), payload, len(payload)),
            "shorter_body": hashed(io.BytesIO(payload[:-1]), payload, len(payload)),
            "stored_size_differs": hashed(io.BytesIO(payload), payload, len(payload) - 1),
            "oversized_read": hashed(_Greedy(), payload, len(payload)),
        },
    }


def job_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Saved refresh jobs: their exact bytes and digests, the jobs they load as, and refusals."""
    neutral = _Neutral(scratch)
    first = _source(scratch, "first", FIRST_CSV, "2026-11-30")
    second = _source(scratch, "second", SECOND_CSV, "2026-10-20")
    refresh, preparation = modules.refresh, modules.job_preparation
    checkouts = [refresh.RefreshSource(item.manifest, item.root) for item in (first, second)]
    remotes = [
        refresh.RemoteRefreshSource(item.manifest, _options(modules, item.commit))
        for item in (first, second)
    ]
    storage = modules.S3Storage(
        bucket="example-bucket",
        endpoint_url="http://127.0.0.1:3900",
        region="example-region",
        key_prefix="raw/ons",
    )
    jobs, objects, data = scratch / "jobs", scratch / "objects", scratch / "data"
    cases: dict[str, dict[str, Any]] = {
        "checkout_local": {
            "path": jobs / "checkout.json",
            "sources": checkouts,
            "object_root": objects,
            "output_root": data,
            "max_source_age_days": 60,
        },
        "https_s3_load_only": {
            "path": jobs / "https.json",
            "sources": remotes,
            "object_root": None,
            "object_store": storage,
            "output_root": data,
            "load_only": True,
        },
        "mixed_nested": {
            "path": jobs / "nested" / "mixed.json",
            "sources": [checkouts[0], remotes[1]],
            "object_root": objects,
            "output_root": data,
        },
    }
    results: dict[str, Any] = {}
    for name, arguments in cases.items():
        prepared = preparation.prepare_refresh_job(as_of=AS_OF, **arguments)
        preparation.save_refresh_job(prepared)
        results[name] = {
            "path": neutral.paths(prepared.path.as_posix()),
            "content": prepared.content.decode("utf-8"),
            "sha256": prepared.sha256,
            "saved_bytes_match": prepared.path.read_bytes() == prepared.content,
            "loaded": neutral.value(modules.refresh_job.load_refresh_job(prepared.path)),
        }

    def refused(**arguments: Any) -> str:
        prepare = partial(preparation.prepare_refresh_job, as_of=AS_OF, **arguments)
        return neutral.paths(_outcome(prepare))

    local = {"object_root": objects, "output_root": data}
    other = _options(modules, second.commit, timeout_seconds=5)
    results["refusals"] = {
        "existing": refused(**cases["checkout_local"]),
        "two_stores": refused(
            path=jobs / "two.json", sources=checkouts, object_store=storage, **local
        ),
        "no_store": refused(
            path=jobs / "none.json", sources=checkouts, object_root=None, output_root=data
        ),
        "no_sources": refused(path=jobs / "empty.json", sources=[], **local),
        "fetch_settings_differ": refused(
            path=jobs / "differ.json",
            sources=[remotes[0], refresh.RemoteRefreshSource(second.manifest, other)],
            **local,
        ),
        "inside_checkout": refused(path=first.root / "job.json", sources=checkouts, **local),
        "stale": refused(
            path=jobs / "stale.json", sources=checkouts, max_source_age_days=10, **local
        ),
    }
    base = json.loads(results["checkout_local"]["content"])
    crafted: dict[str, bytes] = {
        "duplicate_key": b'{"schema_version": 1, "schema_version": 1}',
        "constant": b'{"schema_version": NaN}',
        "not_utf8": b"\xff",
        "too_large": b" " * (256 * 1024 + 1),
    }
    for name, document in {
        "schema_version": base | {"schema_version": 2},
        "unknown_field": base | {"extra": 1},
        "two_stores": base | {"object_store": {"backend": "s3", "bucket": "example-bucket"}},
        "backend": {key: value for key, value in base.items() if key != "object_root"}
        | {"object_store": {"backend": "other", "bucket": "example-bucket"}},
        "fetch_without_https": base | {"fetch": {"timeout_seconds": 5}},
        "transport": base | {"sources": [base["sources"][0] | {"transport": "other"}]},
        "source_age": base | {"max_source_age_days": -1},
        "load_only": base | {"load_only": "yes"},
        "manifest_digest": base | {"sources": [base["sources"][0] | {"manifest_sha256": "A"}]},
    }.items():
        crafted[name] = json.dumps(document).encode("utf-8")
    results["crafted"] = {}
    for name, raw in crafted.items():
        path = jobs / "crafted" / f"{name}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        load = partial(modules.refresh_job.load_refresh_job, path)
        results["crafted"][name] = neutral.paths(_outcome(load))
    return results


def refresh_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """A saved job's refresh and rerun, its failures, the curated layout, tables and catalog,
    and the monitor and job status before and after the failures."""
    neutral = _Neutral(scratch)
    first = _source(scratch, "first", FIRST_CSV, "2026-11-30")
    second = _source(scratch, "second", SECOND_CSV, "2026-10-20")
    broken = _source(scratch, "broken", BROKEN_CSV, "2026-11-30")
    refresh, data = modules.refresh, scratch / "data"
    job_path = scratch / "jobs" / "refresh.json"
    job = _save_job(
        modules,
        path=job_path,
        sources=[refresh.RefreshSource(item.manifest, item.root) for item in (first, second)],
        object_root=scratch / "objects",
        output_root=data,
        max_source_age_days=60,
    )
    store = modules.LocalBlobStore(job.object_root)

    def run(**changes: Any) -> Any:
        arguments = {
            "sources": job.sources,
            "max_source_age_days": job.max_source_age_days,
            "as_of": AS_OF,
            "job_sha256": job.sha256,
        }
        return refresh.refresh_ons_pay(store=store, output_root=data, **(arguments | changes))

    def documents(seen: set[str]) -> dict[str, str]:
        neutral.index(data)
        paths = sorted((data / "manifests").iterdir())
        return {path.name: neutral.document(path) for path in paths if path.name not in seen}

    vintage_key = modules.catalog.VintageKey
    key = vintage_key(1, first.commit, first.sha256)

    def monitored(**arguments: Any) -> dict[str, str]:
        report = modules.monitor.monitor_ons_pay(data_root=data, now=CHECKED, **arguments)
        return {
            "json": neutral.text(json.dumps(report.to_dict(), indent=2)),
            "prometheus": neutral.text(modules.monitor.format_prometheus(report)),
        }

    def status(hours: float | None) -> str:
        report = modules.job_status.inspect_ons_pay_job(
            job_path=job_path, max_success_age_hours=hours, now=CHECKED
        )
        return neutral.text(json.dumps(report.to_dict(), indent=2))

    results: dict[str, Any] = {}
    results["never_run"] = status(24.0)
    runs = [run(), run()]
    results["documents"] = documents(set())
    results["runs"] = neutral.value(runs)
    results["layout"] = _layout(scratch)
    curated = sorted(data.glob(f"*/{DATASET}/v1/{first.commit}/{first.sha256}/*.parquet"))
    results["tables"] = {path.name: _table(path) for path in curated}
    catalog = modules.catalog.CuratedCatalog(data)
    vintages = catalog.list_vintages()
    verify = modules.catalog.CuratedCatalog.verify_vintage_tables
    unknown = vintage_key(1, "0" * 40, "0" * 64)
    results["catalog"] = {
        "vintages": neutral.value(vintages),
        "tables": [_outcome(partial(verify, vintage)) for vintage in vintages],
        "geography_year": neutral.value(
            catalog.geography_year(vintages[0], geography=None, pay_year=None, limit=10, offset=0)
        ),
        "geography_year_filtered": neutral.value(
            catalog.geography_year(
                vintages[1],
                geography="Local Authority District",
                pay_year=2024,
                limit=1,
                offset=0,
            )
        ),
        "area_trend": neutral.value(
            catalog.area_trend(
                vintages[0], area_code="A001", start_year=2023, end_year=None, limit=2, offset=1
            )
        ),
        "unknown": _outcome(partial(catalog.get_vintage, unknown)),
    }
    results["monitor"] = {
        "healthy": monitored(
            key=key,
            max_source_age_days=30,
            max_refresh_age_hours=24.0,
            max_missing_pay_percent=50.0,
        ),
        "unhealthy": monitored(
            key=vintage_key(1, second.commit, second.sha256),
            max_source_age_days=30,
            max_refresh_age_hours=0.5,
            max_missing_pay_percent=0.0,
        ),
        "unknown_vintage": monitored(key=unknown),
        "refused": _outcome(
            partial(
                modules.monitor.monitor_ons_pay,
                data_root=data,
                key=key,
                workflow="transform",
                max_refresh_age_hours=1.0,
                now=CHECKED,
            )
        ),
    }
    results["job_status"] = {"fresh": status(24.0), "stale": status(0.5)}
    seen = set(results["documents"])
    results["failures"] = {
        "stale": neutral.paths(_outcome(partial(run, as_of=date(2027, 2, 1)))),
        "curation": neutral.paths(
            _outcome(
                partial(
                    run,
                    sources=[refresh.RefreshSource(broken.manifest, broken.root)],
                    job_sha256=None,
                )
            )
        ),
    }
    results["failure_documents"] = documents(seen)
    results["after_failures"] = {
        "monitor": monitored(key=key, max_refresh_age_hours=24.0),
        "job_status": status(24.0),
    }
    return results


def load_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """A saved load-only job, load verification, transformation and its audits, and the
    transformation monitor and job status, before and after the stored raw bytes change."""
    neutral = _Neutral(scratch)
    first = _source(scratch, "first", FIRST_CSV, "2026-11-30")
    second = _source(scratch, "second", SECOND_CSV, "2026-10-20")
    refresh, transform, data = modules.refresh, modules.transform, scratch / "data"
    job_path = scratch / "jobs" / "load.json"
    job = _save_job(
        modules,
        path=job_path,
        sources=[refresh.RefreshSource(item.manifest, item.root) for item in (first, second)],
        object_root=scratch / "objects",
        output_root=data,
        max_source_age_days=60,
        load_only=True,
    )
    store = modules.LocalBlobStore(job.object_root)
    loaded = refresh.refresh_ons_pay(
        sources=job.sources,
        store=store,
        output_root=data,
        max_source_age_days=60,
        as_of=AS_OF,
        job_sha256=job.sha256,
        load_only=True,
    )
    audit = loaded.receipt_path
    audit_sha256 = _digest(audit.read_bytes())
    verify = partial(
        modules.load_verification.verify_ons_pay_load,
        load_audit=audit,
        object_root=job.object_root,
        now=CHECKED,
    )

    def verified(**arguments: Any) -> str:
        return neutral.text(json.dumps(verify(**arguments).to_dict(), indent=2))

    key = modules.catalog.VintageKey(1, first.commit, first.sha256)

    def monitored(**arguments: Any) -> dict[str, str]:
        report = modules.monitor.monitor_ons_pay(
            data_root=data, key=key, workflow="transform", now=CHECKED, **arguments
        )
        return {
            "json": neutral.text(json.dumps(report.to_dict(), indent=2)),
            "prometheus": neutral.text(modules.monitor.format_prometheus(report)),
        }

    def status() -> str:
        report = modules.job_status.inspect_ons_pay_job(
            job_path=job_path, max_success_age_hours=24.0, now=CHECKED
        )
        return neutral.text(json.dumps(report.to_dict(), indent=2))

    def audits() -> Any:
        return neutral.value(modules.transform_audits.read_transform_audits(data, CHECKED))

    neutral.index(data)
    results: dict[str, Any] = {"load": neutral.value(loaded)}
    results["verification"] = {
        "healthy": verified(expected_load_sha256=audit_sha256, max_source_age_days=60),
        "stale": verified(max_source_age_days=10),
        "other_digest": _outcome(partial(verify, expected_load_sha256="0" * 64)),
        "budget": _outcome(partial(verify, max_total_bytes=10)),
        "two_stores": _outcome(
            partial(verify, object_store=modules.S3Storage(bucket="example-bucket"))
        ),
    }
    plan = transform.plan_ons_pay_transform(load_audit=audit, expected_load_sha256=audit_sha256)
    transformed = [
        transform.transform_ons_pay(
            load_audit=audit, store=store, output_root=data, expected_load_sha256=audit_sha256
        ),
        transform.transform_ons_pay(load_audit=audit, store=store, output_root=data),
    ]
    neutral.index(data)
    results["plan"] = neutral.value(plan)
    results["transformed"] = [
        neutral.value({"run_id": item.run_id, "receipt_path": item.receipt_path})
        for item in transformed
    ]
    paths = sorted((data / "manifests").iterdir())
    results["documents"] = {path.name: neutral.document(path) for path in paths}
    results["transform_audits"] = audits()
    results["monitor"] = monitored(max_transform_age_hours=24.0, max_source_age_days=30)
    results["job_status"] = status()
    raw = job.object_root / "canonical" / DATASET / first.sha256 / "raw"
    raw /= "gross-median-weekly-pay.csv"
    original = raw.read_bytes()
    raw.write_bytes(original[:-1] + b"#")
    results["changed"] = {"checksum": verified()}
    raw.write_bytes(original[:-1])
    results["changed"]["size"] = verified()
    raw.unlink()
    results["changed"]["missing"] = verified()
    failed = partial(transform.transform_ons_pay, load_audit=audit, store=store, output_root=data)
    results["changed"]["transform"] = neutral.paths(_outcome(failed))
    neutral.index(data)
    seen = set(results["documents"])
    paths = sorted((data / "manifests").iterdir())
    results["changed"]["documents"] = {
        path.name: neutral.document(path) for path in paths if path.name not in seen
    }
    results["changed"]["transform_audits"] = audits()
    results["changed"]["monitor"] = monitored(max_transform_age_hours=24.0)
    results["layout"] = _layout(scratch)
    return results


def s3_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """An HTTPS load into S3 from a saved job, its rerun, and verification through S3."""
    neutral = _Neutral(scratch)
    first = _source(scratch, "first", FIRST_CSV, "2026-11-30")
    second = _source(scratch, "second", SECOND_CSV, "2026-10-20")
    data = scratch / "data"
    storage = modules.S3Storage(
        bucket="example-bucket",
        endpoint_url="http://127.0.0.1:3900",
        region="example-region",
        key_prefix="raw/ons",
    )
    client = _MemoryS3()
    store = modules.S3BlobStore(client, "example-bucket", "raw/ons")
    opener = _Opener({item.uri: item.payload for item in (first, second)})
    job = _save_job(
        modules,
        path=scratch / "jobs" / "s3.json",
        sources=[
            modules.refresh.RemoteRefreshSource(item.manifest, _options(modules, item.commit))
            for item in (first, second)
        ],
        object_root=None,
        object_store=storage,
        output_root=data,
        load_only=True,
    )
    results: dict[str, Any] = {}
    with (
        _patched(modules.fetch, build_opener=lambda *handlers: opener),
        _patched(modules.S3Storage, open=lambda self: store),
    ):
        runs = [
            modules.refresh.refresh_ons_pay(
                sources=job.sources,
                store=job.object_store.open(),
                output_root=data,
                as_of=AS_OF,
                job_sha256=job.sha256,
                load_only=True,
            )
            for _ in range(2)
        ]
        verify = partial(
            modules.load_verification.verify_ons_pay_load,
            load_audit=runs[0].receipt_path,
            object_store=job.object_store,
            now=CHECKED,
        )
        reports = [verify()]
        remote = f"raw/ons/canonical/{DATASET}/{first.sha256}/raw/gross-median-weekly-pay.csv"
        client.objects[remote] = client.objects[remote][:-1] + b"#"
        reports.append(verify())
        del client.objects[remote]
        reports.append(verify())
    neutral.index(data)
    results["requests"] = opener.requests
    results["calls"] = client.calls
    results["runs"] = neutral.value(runs)
    paths = sorted((data / "manifests").iterdir())
    results["documents"] = {path.name: neutral.document(path) for path in paths}
    results["verification"] = [
        neutral.text(json.dumps(report.to_dict(), indent=2)) for report in reports
    ]
    return results


def cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Each command's output: saving, previewing and running jobs, job status, load
    verification, transformation, curation and the monitor's JSON, metrics and textfile. The
    documents the commands write are those of the scenarios above."""
    neutral = _Neutral(scratch)
    first = _source(scratch, "first", FIRST_CSV, "2026-11-30")
    second = _source(scratch, "second", SECOND_CSV, "2026-10-20")
    objects, data, job = scratch / "objects", scratch / "data", scratch / "jobs" / "refresh.json"
    raw, loads, load_job = scratch / "raw", scratch / "loads", scratch / "jobs" / "load.json"
    curated, textfile = scratch / "curated", scratch / "metrics" / "ons_pay.prom"

    def run(main: Callable[[list[str]], None], *arguments: Path | str) -> dict[str, Any]:
        result = _captured(partial(main, [str(argument) for argument in arguments]), neutral)
        for directory in (data, loads, curated):
            neutral.index(directory)
        return {
            "status": result["status"],
            "stdout": neutral.text(result["stdout"]),
            "stderr": result["stderr"],
        }

    refresh_cli, monitor_cli = modules.refresh_cli.main, modules.monitor_cli.main
    sources = ("--source", first.manifest, first.root, "--source", second.manifest, second.root)
    vintage = ("--registry-commit", first.commit, "--source-sha256", first.sha256)
    results: dict[str, Any] = {}
    results["save_job"] = run(
        refresh_cli,
        *sources,
        "--object-root",
        objects,
        "--output-root",
        data,
        "--max-source-age-days",
        "60",
        "--save-job",
        job,
    )
    results["saved_job"] = job.read_bytes().decode("utf-8")
    results["preview_job"] = run(refresh_cli, "--job", job, "--dry-run")
    results["run_job"] = run(refresh_cli, "--job", job)
    results["job_status"] = run(
        modules.job_status_cli.main, "--job", job, "--max-success-age-hours", "24"
    )
    textfile.parent.mkdir()
    results["monitor_textfile"] = run(
        monitor_cli,
        "--data-root",
        data,
        *vintage,
        "--max-source-age-days",
        "30",
        "--max-refresh-age-hours",
        "24",
        "--format",
        "prometheus",
        "--textfile",
        textfile,
    )
    # The textfile holds exactly the metrics the command printed, with LF line ends.
    written = textfile.read_bytes()
    results["textfile_is_stdout"] = b"\r" not in written and (
        neutral.text(written.decode("utf-8")) == results["monitor_textfile"]["stdout"]
    )
    results["monitor_json"] = run(
        monitor_cli,
        "--data-root",
        data,
        "--registry-commit",
        second.commit,
        "--source-sha256",
        second.sha256,
        "--max-source-age-days",
        "30",
    )
    results["load"] = run(
        refresh_cli, *sources, "--object-root", raw, "--output-root", loads, "--load-only"
    )
    results["save_load_job"] = run(
        refresh_cli,
        *sources[:3],
        "--object-root",
        raw,
        "--output-root",
        loads,
        "--load-only",
        "--save-job",
        load_job,
    )
    results["run_load_job"] = run(refresh_cli, "--job", load_job)
    audit = sorted((loads / "manifests").glob("ons_pay_load_*.json"))[0]
    results["load_verify"] = run(
        modules.load_verification_cli.main,
        "--load-audit",
        audit,
        "--object-root",
        raw,
        "--max-source-age-days",
        "60",
    )
    transform_cli = modules.transform_cli.main
    results["transform_preview"] = run(
        transform_cli,
        "--load-audit",
        audit,
        "--object-root",
        raw,
        "--output-root",
        loads,
        "--dry-run",
    )
    results["transform"] = run(
        transform_cli,
        "--load-audit",
        audit,
        "--load-sha256",
        _digest(audit.read_bytes()),
        "--object-root",
        raw,
        "--output-root",
        loads,
    )
    results["monitor_transform"] = run(
        monitor_cli,
        "--data-root",
        loads,
        *vintage,
        "--workflow",
        "transform",
        "--max-transform-age-hours",
        "24",
        "--format",
        "prometheus",
    )
    receipt = sorted((data / "manifests").glob("registry_handoff_ingestion_*.json"))[0]
    results["curate"] = run(
        modules.curation_cli.main,
        "--receipt",
        receipt,
        "--object-root",
        objects,
        "--output-root",
        curated,
    )
    results["refusals"] = {
        "job_status_without_job": run(modules.job_status_cli.main),
        "job_with_settings": run(refresh_cli, "--job", job, "--output-root", data),
        "transform_without_store": run(
            transform_cli, "--load-audit", audit, "--output-root", loads
        ),
        "load_verify_missing_audit": run(
            modules.load_verification_cli.main,
            "--load-audit",
            scratch / "missing.json",
            "--object-root",
            raw,
        ),
    }
    return results


def batch_audit_scenarios(modules: Any, scratch: Path) -> dict[str, str]:
    """How audit readers take timestamps."""

    def parsed(value: object) -> str:
        try:
            return str(modules.batch_audit.aware_utc(value).isoformat())
        except Exception as error:
            return f"{type(error).__name__}: {error}"

    values: list[object] = [
        "2026-12-07T12:00:00+00:00",
        "2026-12-07T12:00:00Z",
        "2026-12-07T13:30:00+01:30",
        "2026-12-07T12:00:00",
        "yesterday",
        1767225600,
    ]
    return {repr(value): parsed(value) for value in values}


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own empty directory under ``scratch``."""
    results: dict[str, Any] = {}
    with _fixed(modules):
        for name, scenario in (
            ("sql", sql_scenarios),
            ("jobs", job_scenarios),
            ("refresh", refresh_scenarios),
            ("load", load_scenarios),
            ("s3", s3_scenarios),
            ("cli", cli_scenarios),
            ("batch_audit", batch_audit_scenarios),
        ):
            directory = scratch / name
            directory.mkdir()
            results[name] = scenario(modules, directory)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "batch_audit": {
        "'2026-12-07T12:00:00'": "MonitorError: refresh audit timestamp must carry a timezone",
        "'2026-12-07T12:00:00+00:00'": "2026-12-07T12:00:00+00:00",
        "'2026-12-07T12:00:00Z'": "2026-12-07T12:00:00+00:00",
        "'2026-12-07T13:30:00+01:30'": "2026-12-07T12:00:00+00:00",
        "'yesterday'": "MonitorError: invalid refresh audit timestamp",
        "1767225600": "MonitorError: refresh audit timestamp must be ISO text",
    },
    "cli": {
        "curate": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "run_id": "0000000000000000000000000000002b",\n'
                '  "source_rows": 7,\n'
                '  "rows_with_pay": 6,\n'
                '  "rows_without_pay": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/curated/silver/ons-gross-median-weekly-'
                "pay/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a"
                "57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/observations.pa"
                'rquet",\n'
                '      "rows": 7,\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/curated/gold/ons-gross-median-weekly-pa'
                "y/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/geography_year.pa"
                'rquet",\n'
                '      "rows": 5,\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/curated/gold/ons-gross-median-weekly-pa'
                "y/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/local_authority_y"
                'oy.parquet",\n'
                '      "rows": 6,\n'
                '      "status": "published"\n'
                "    }\n"
                "  ],\n"
                '  "receipt_path": "<scratch>/curated/manifests/ons_pay_curation_'
                '0000000000000000000000000000002b.json"\n'
                "}\n"
            ),
        },
        "job_status": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "checked_at_utc": "2026-12-07T12:01:38+00:00",\n'
                '  "status": "success",\n'
                '  "matching_runs": 1,\n'
                '  "latest_run": {\n'
                '    "run_id": "0000000000000000000000000000001e",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '00000000000000000000000000001e.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:01:23+00:00",\n'
                '    "completed_at": "2026-12-07T12:01:34+00:00",\n'
                '    "duration_seconds": 11.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "latest_success": {\n'
                '    "run_id": "0000000000000000000000000000001e",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '00000000000000000000000000001e.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:01:23+00:00",\n'
                '    "completed_at": "2026-12-07T12:01:34+00:00",\n'
                '    "duration_seconds": 11.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "last_success_age_hours": 0.0011111111111111111,\n'
                '  "max_success_age_hours": 24.0,\n'
                '  "schema_version": 1\n'
                "}\n"
            ),
        },
        "load": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "success",\n'
                '  "run_id": "00000000000000000000000000000023",\n'
                '  "vintages_completed": 2,\n'
                '  "objects_published": 2,\n'
                '  "objects_reused": 0,\n'
                '  "load_only": true,\n'
                '  "receipt_path": "<scratch>/loads/manifests/ons_pay_load_000000'
                '00000000000000000000000023.json"\n'
                "}\n"
            ),
        },
        "load_verify": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "healthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T12:01:56+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/loads/manifests/ons_pay_load_000000000000000000000000'
                '00000023.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                "loads/manifests/ons_pay_load_00000000000000000000000000000023.js"
                'on>",\n'
                '  "load_run_id": "00000000000000000000000000000023",\n'
                '  "load_job_sha256": null,\n'
                '  "object_root": "<scratch>/raw",\n'
                '  "max_source_age_days": 60,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 2,\n'
                '  "bytes_verified": 1542,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/loads/manifests/registry_handoff_ingestion_0000000000'
                '0000000000000000000024.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "loads/manifests/registry_handoff_ingestion_000000000000000000000"
                '00000000024.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": true,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 725,\n'
                '      "bytes_read": 725,\n'
                '      "observed_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "integrity": "verified"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/loads/manifests/registry_handoff_ingestion_0000000000'
                '0000000000000000000025.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "loads/manifests/registry_handoff_ingestion_000000000000000000000"
                '00000000025.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": true,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "monitor_json": {
            "status": 1,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "checked_at_utc": "2026-12-07T12:01:40+00:00",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "  },\n"
                '  "status": "unhealthy",\n'
                '  "checks": [\n'
                "    {\n"
                '      "name": "curation_integrity",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Pinned receipts/hashes match"\n'
                "    },\n"
                "    {\n"
                '      "name": "table_contract",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Silver/Gold row, schema, and lineage checks passed"\n'
                "    },\n"
                "    {\n"
                '      "name": "source_freshness",\n'
                '      "state": "fail",\n'
                '      "observed": 48,\n'
                '      "threshold": 30,\n'
                '      "detail": "Source retrieval age breached SLA"\n'
                "    },\n"
                "    {\n"
                '      "name": "missing_pay_rate",\n'
                '      "state": "skipped",\n'
                '      "observed": 12.5,\n'
                '      "threshold": null,\n'
                '      "detail": "No suppression-rate SLA configured"\n'
                "    },\n"
                "    {\n"
                '      "name": "refresh_audit_integrity",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": null,\n'
                '      "detail": "Refresh audit log passed schema/identity checks"\n'
                "    },\n"
                "    {\n"
                '      "name": "last_batch",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Latest refresh batch succeeded"\n'
                "    },\n"
                "    {\n"
                '      "name": "vintage_refresh_success",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Selected vintage has a successful refresh audit"\n'
                "    },\n"
                "    {\n"
                '      "name": "refresh_recency",\n'
                '      "state": "skipped",\n'
                '      "observed": 0.0016666666666666668,\n'
                '      "threshold": null,\n'
                '      "detail": "No refresh-age SLA configured"\n'
                "    }\n"
                "  ],\n"
                '  "metrics": {\n'
                '    "curation_integrity": 1,\n'
                '    "table_integrity": 1,\n'
                '    "source_age_days": 48,\n'
                '    "source_rows": 8,\n'
                '    "rows_without_pay": 1,\n'
                '    "missing_pay_percent": 12.5,\n'
                '    "geography_year_rows": 5,\n'
                '    "local_authority_yoy_rows": 7,\n'
                '    "refresh_audit_integrity": 1,\n'
                '    "last_batch_success": 1,\n'
                '    "last_vintage_refresh_age_hours": 0.0016666666666666668\n'
                "  },\n"
                '  "latest_batch_run_id": "0000000000000000000000000000001e",\n'
                '  "latest_vintage_success_run_id": '
                '"0000000000000000000000000000001e"\n'
                "}\n"
            ),
        },
        "monitor_textfile": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                "passed (1=yes).\n"
                "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                "the last completed monitoring evaluation.\n"
                "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                'y_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha25'
                '6="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9'
                '0fc"} 1796644899\n'
                "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                "monitoring checks.\n"
                "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                'mit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2c'
                'f9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 0\n'
                "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                "monitoring checks, including unconfigured SLAs.\n"
                "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                'mmit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2'
                'cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                "and content hashes verified (1=yes).\n"
                "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_table_integrity All three curated table "
                "schemas, rows and lineage verified (1=yes).\n"
                "# TYPE dpl_ons_pay_table_integrity gauge\n"
                'dpl_ons_pay_table_integrity{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                "retrieval in UTC calendar days.\n"
                "# TYPE dpl_ons_pay_source_age_days gauge\n"
                'dpl_ons_pay_source_age_days{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 7\n'
                "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                "# TYPE dpl_ons_pay_source_rows gauge\n"
                'dpl_ons_pay_source_rows{model_version="1",registry_commit="bb0ed'
                'aa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb825b'
                'c24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 7\n'
                "# HELP dpl_ons_pay_rows_without_pay Number of source "
                "observations lacking numeric pay.\n"
                "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                'bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4f'
                'b825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                "observations without reported pay.\n"
                "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} '
                "14.285714285714286\n"
                "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                "geography-year summary rows.\n"
                "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 5\n'
                "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                "local-authority trend rows.\n"
                "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                'commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256='
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                'c"} 6\n'
                "# HELP dpl_ons_pay_refresh_audit_integrity Refresh audit log is "
                "present and valid (1=yes).\n"
                "# TYPE dpl_ons_pay_refresh_audit_integrity gauge\n"
                'dpl_ons_pay_refresh_audit_integrity{model_version="1",registry_c'
                'ommit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="'
                '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_last_batch_success Latest ONS pay refresh "
                "batch succeeded (1=yes).\n"
                "# TYPE dpl_ons_pay_last_batch_success gauge\n"
                'dpl_ons_pay_last_batch_success{model_version="1",registry_commit'
                '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                "# HELP dpl_ons_pay_last_vintage_refresh_age_hours Hours since "
                "last successful refresh of this pinned vintage.\n"
                "# TYPE dpl_ons_pay_last_vintage_refresh_age_hours gauge\n"
                'dpl_ons_pay_last_vintage_refresh_age_hours{model_version="1",reg'
                'istry_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_s'
                'ha256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a95'
                '7df90fc"} 0.001388888888888889\n'
            ),
        },
        "monitor_transform": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                "passed (1=yes).\n"
                "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                'ow="transform"} 1\n'
                "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                "the last completed monitoring evaluation.\n"
                "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                'y_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha25'
                '6="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9'
                '0fc",workflow="transform"} 1796644927\n'
                "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                "monitoring checks.\n"
                "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                'mit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2c'
                'f9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",'
                'workflow="transform"} 0\n'
                "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                "monitoring checks, including unconfigured SLAs.\n"
                "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                'mmit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2'
                'cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"'
                ',workflow="transform"} 2\n'
                "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                "and content hashes verified (1=yes).\n"
                "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wor'
                'kflow="transform"} 1\n'
                "# HELP dpl_ons_pay_table_integrity All three curated table "
                "schemas, rows and lineage verified (1=yes).\n"
                "# TYPE dpl_ons_pay_table_integrity gauge\n"
                'dpl_ons_pay_table_integrity{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                'ow="transform"} 1\n'
                "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                "retrieval in UTC calendar days.\n"
                "# TYPE dpl_ons_pay_source_age_days gauge\n"
                'dpl_ons_pay_source_age_days{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                'ow="transform"} 7\n'
                "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                "# TYPE dpl_ons_pay_source_rows gauge\n"
                'dpl_ons_pay_source_rows{model_version="1",registry_commit="bb0ed'
                'aa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb825b'
                'c24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workflow="'
                'transform"} 7\n'
                "# HELP dpl_ons_pay_rows_without_pay Number of source "
                "observations lacking numeric pay.\n"
                "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                'bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4f'
                'b825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workf'
                'low="transform"} 1\n'
                "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                "observations without reported pay.\n"
                "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wo'
                'rkflow="transform"} 14.285714285714286\n'
                "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                "geography-year summary rows.\n"
                "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wo'
                'rkflow="transform"} 5\n'
                "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                "local-authority trend rows.\n"
                "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                'commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256='
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                'c",workflow="transform"} 6\n'
                "# HELP dpl_ons_pay_last_transform_batch_success Latest ONS pay "
                "transformation batch succeeded (1=yes).\n"
                "# TYPE dpl_ons_pay_last_transform_batch_success gauge\n"
                'dpl_ons_pay_last_transform_batch_success{model_version="1",regis'
                'try_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha'
                '256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957d'
                'f90fc",workflow="transform"} 1\n'
                "# HELP dpl_ons_pay_transform_audit_integrity Transformation "
                "audit log and linked evidence are present and valid (1=yes).\n"
                "# TYPE dpl_ons_pay_transform_audit_integrity gauge\n"
                'dpl_ons_pay_transform_audit_integrity{model_version="1",registry'
                '_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256'
                '="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90'
                'fc",workflow="transform"} 1\n'
                "# HELP dpl_ons_pay_last_vintage_transform_age_hours Hours since "
                "last successful transformation of this pinned vintage.\n"
                "# TYPE dpl_ons_pay_last_vintage_transform_age_hours gauge\n"
                'dpl_ons_pay_last_vintage_transform_age_hours{model_version="1",r'
                'egistry_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source'
                '_sha256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a'
                '957df90fc",workflow="transform"} 0.0005555555555555556\n'
            ),
        },
        "preview_job": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "planned",\n'
                '  "writes": false,\n'
                '  "max_source_age_days": 60,\n'
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "object_root": "<scratch>/objects",\n'
                '  "output_root": "<scratch>/data",\n'
                '  "vintages": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "manifest_path": "<scratch>/handoff-first.json",\n'
                '      "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '      "source_transport": "checkout"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "manifest_path": "<scratch>/handoff-second.json",\n'
                '      "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '      "source_transport": "checkout"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
        "refusals": {
            "job_status_without_job": {
                "status": 2,
                "stderr": (
                    "Invalid or missing arguments; use data-platform-lab ons-pay-job-status --help."
                ),
                "stdout": "",
            },
            "job_with_settings": {
                "status": 2,
                "stderr": "Saved job settings cannot be overridden; edit the job file.",
                "stdout": "",
            },
            "load_verify_missing_audit": {
                "status": 2,
                "stderr": "Invalid verification arguments or load evidence.",
                "stdout": "",
            },
            "transform_without_store": {
                "status": 2,
                "stderr": "Invalid transformation arguments or load evidence.",
                "stdout": "",
            },
        },
        "run_job": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "success",\n'
                '  "run_id": "0000000000000000000000000000001e",\n'
                '  "vintages_completed": 2,\n'
                '  "objects_published": 2,\n'
                '  "objects_reused": 0,\n'
                '  "parquet_published": 6,\n'
                '  "parquet_reused": 0,\n'
                '  "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_0000'
                '000000000000000000000000001e.json",\n'
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391"\n'
                "}\n"
            ),
        },
        "run_load_job": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "success",\n'
                '  "run_id": "00000000000000000000000000000026",\n'
                '  "vintages_completed": 1,\n'
                '  "objects_published": 0,\n'
                '  "objects_reused": 1,\n'
                '  "load_only": true,\n'
                '  "receipt_path": "<scratch>/loads/manifests/ons_pay_load_000000'
                '00000000000000000000000026.json",\n'
                '  "job_sha256": "28f4f7182b5a6b4bdbdc647edf964c5b1ef009a456afa5d'
                '4d85baea6daf1355d"\n'
                "}\n"
            ),
        },
        "save_job": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "saved",\n'
                '  "writes": true,\n'
                '  "job_path": "<scratch>/jobs/refresh.json",\n'
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "job": {\n'
                '    "load_only": false,\n'
                '    "max_source_age_days": 60,\n'
                '    "object_root": "../objects",\n'
                '    "output_root": "../data",\n'
                '    "schema_version": 1,\n'
                '    "sources": [\n'
                "      {\n"
                '        "manifest_path": "../handoff-first.json",\n'
                '        "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '        "registry_root": "../registry-first",\n'
                '        "transport": "checkout"\n'
                "      },\n"
                "      {\n"
                '        "manifest_path": "../handoff-second.json",\n'
                '        "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '        "registry_root": "../registry-second",\n'
                '        "transport": "checkout"\n'
                "      }\n"
                "    ]\n"
                "  }\n"
                "}\n"
            ),
        },
        "save_load_job": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "saved",\n'
                '  "writes": true,\n'
                '  "job_path": "<scratch>/jobs/load.json",\n'
                '  "job_sha256": "28f4f7182b5a6b4bdbdc647edf964c5b1ef009a456afa5d'
                '4d85baea6daf1355d",\n'
                '  "job": {\n'
                '    "load_only": true,\n'
                '    "max_source_age_days": null,\n'
                '    "object_root": "../raw",\n'
                '    "output_root": "../loads",\n'
                '    "schema_version": 1,\n'
                '    "sources": [\n'
                "      {\n"
                '        "manifest_path": "../handoff-first.json",\n'
                '        "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '        "registry_root": "../registry-first",\n'
                '        "transport": "checkout"\n'
                "      }\n"
                "    ]\n"
                "  }\n"
                "}\n"
            ),
        },
        "saved_job": (
            "{\n"
            '  "load_only": false,\n'
            '  "max_source_age_days": 60,\n'
            '  "object_root": "../objects",\n'
            '  "output_root": "../data",\n'
            '  "schema_version": 1,\n'
            '  "sources": [\n'
            "    {\n"
            '      "manifest_path": "../handoff-first.json",\n'
            '      "manifest_sha256": '
            '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
            '      "registry_root": "../registry-first",\n'
            '      "transport": "checkout"\n'
            "    },\n"
            "    {\n"
            '      "manifest_path": "../handoff-second.json",\n'
            '      "manifest_sha256": '
            '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
            '      "registry_root": "../registry-second",\n'
            '      "transport": "checkout"\n'
            "    }\n"
            "  ]\n"
            "}\n"
        ),
        "textfile_is_stdout": True,
        "transform": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "success",\n'
                '  "run_id": "00000000000000000000000000000028",\n'
                '  "receipt_path": "<scratch>/loads/manifests/ons_pay_transform_0'
                '0000000000000000000000000000028.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                "loads/manifests/ons_pay_load_00000000000000000000000000000023.js"
                'on>",\n'
                '  "vintages_completed": 2,\n'
                '  "source_rows": 15,\n'
                '  "parquet_published": 6,\n'
                '  "parquet_reused": 0\n'
                "}\n"
            ),
        },
        "transform_preview": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "status": "planned",\n'
                '  "writes": false,\n'
                '  "model_version": 1,\n'
                '  "load_audit_sha256": "<sha256 of '
                "loads/manifests/ons_pay_load_00000000000000000000000000000023.js"
                'on>",\n'
                '  "load_run_id": "00000000000000000000000000000023",\n'
                '  "load_job_sha256": null,\n'
                '  "object_root": "<scratch>/raw",\n'
                '  "output_root": "<scratch>/loads",\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/loads/manifests/registry_handoff_ingestion_0000000000'
                '0000000000000000000024.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "loads/manifests/registry_handoff_ingestion_000000000000000000000"
                '00000000024.json>"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/loads/manifests/registry_handoff_ingestion_0000000000'
                '0000000000000000000025.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "loads/manifests/registry_handoff_ingestion_000000000000000000000"
                '00000000025.json>"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
        },
    },
    "jobs": {
        "checkout_local": {
            "content": (
                "{\n"
                '  "load_only": false,\n'
                '  "max_source_age_days": 60,\n'
                '  "object_root": "../objects",\n'
                '  "output_root": "../data",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "manifest_path": "../handoff-first.json",\n'
                '      "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '      "registry_root": "../registry-first",\n'
                '      "transport": "checkout"\n'
                "    },\n"
                "    {\n"
                '      "manifest_path": "../handoff-second.json",\n'
                '      "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '      "registry_root": "../registry-second",\n'
                '      "transport": "checkout"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
            "loaded": {
                "load_only": False,
                "max_source_age_days": 60,
                "object_root": "<scratch>/objects",
                "object_store": None,
                "output_root": "<scratch>/data",
                "sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a648e9bde92e8044391",
                "sources": [
                    {
                        "expected_manifest_sha256": (
                            "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09"
                        ),
                        "manifest_path": "<scratch>/handoff-first.json",
                        "registry_root": "<scratch>/registry-first",
                    },
                    {
                        "expected_manifest_sha256": (
                            "54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641"
                        ),
                        "manifest_path": "<scratch>/handoff-second.json",
                        "registry_root": "<scratch>/registry-second",
                    },
                ],
            },
            "path": "<scratch>/jobs/checkout.json",
            "saved_bytes_match": True,
            "sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a648e9bde92e8044391",
        },
        "crafted": {
            "backend": "RefreshJobError: Refresh job object_store requires backend s3.",
            "constant": "RefreshJobError: Refresh job contains a non-finite JSON number.",
            "duplicate_key": "RefreshJobError: Refresh job contains a duplicate field.",
            "fetch_without_https": (
                "RefreshJobError: Refresh job fetch settings require an HTTPS source."
            ),
            "load_only": "RefreshJobError: Refresh job load_only must be a boolean.",
            "manifest_digest": (
                "RefreshJobError: Refresh job requires a lowercase handoff SHA-256 per source."
            ),
            "not_utf8": "RefreshJobError: Cannot read a valid refresh job.",
            "schema_version": "RefreshJobError: Refresh job requires schema_version 1.",
            "source_age": (
                "RefreshJobError: Refresh job source age must be a non-negative integer or null."
            ),
            "too_large": "RefreshJobError: Refresh job exceeds the 256 KiB limit.",
            "transport": (
                "RefreshJobError: Refresh job source transport must be https or checkout."
            ),
            "two_stores": (
                "RefreshJobError: Choose exactly one local object_root or S3 object_store."
            ),
            "unknown_field": "RefreshJobError: Refresh job has missing or unsupported fields.",
        },
        "https_s3_load_only": {
            "content": (
                "{\n"
                '  "fetch": {\n'
                '    "max_attempts": 3,\n'
                '    "max_object_bytes": 4096,\n'
                '    "max_source_bytes": 8192,\n'
                '    "retry_delay_seconds": 2,\n'
                '    "reuse_verified": true,\n'
                '    "timeout_seconds": 12.5\n'
                "  },\n"
                '  "load_only": true,\n'
                '  "max_source_age_days": null,\n'
                '  "object_store": {\n'
                '    "backend": "s3",\n'
                '    "bucket": "example-bucket",\n'
                '    "endpoint_url": "http://127.0.0.1:3900",\n'
                '    "key_prefix": "raw/ons",\n'
                '    "region": "example-region"\n'
                "  },\n"
                '  "output_root": "../data",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "manifest_path": "../handoff-first.json",\n'
                '      "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "transport": "https"\n'
                "    },\n"
                "    {\n"
                '      "manifest_path": "../handoff-second.json",\n'
                '      "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "transport": "https"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
            "loaded": {
                "load_only": True,
                "max_source_age_days": None,
                "object_root": None,
                "object_store": {
                    "bucket": "example-bucket",
                    "endpoint_url": "http://127.0.0.1:3900",
                    "key_prefix": "raw/ons",
                    "region": "example-region",
                },
                "output_root": "<scratch>/data",
                "sha256": "e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81946a43adc4789591e",
                "sources": [
                    {
                        "expected_manifest_sha256": (
                            "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09"
                        ),
                        "fetch_options": {
                            "commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "max_attempts": 3,
                            "max_object_bytes": 4096,
                            "max_total_bytes": 8192,
                            "repository": "DiogoRibeiro7/data",
                            "retry_delay_seconds": 2,
                            "reuse_verified": True,
                            "timeout_seconds": 12.5,
                        },
                        "manifest_path": "<scratch>/handoff-first.json",
                    },
                    {
                        "expected_manifest_sha256": (
                            "54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641"
                        ),
                        "fetch_options": {
                            "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "max_attempts": 3,
                            "max_object_bytes": 4096,
                            "max_total_bytes": 8192,
                            "repository": "DiogoRibeiro7/data",
                            "retry_delay_seconds": 2,
                            "reuse_verified": True,
                            "timeout_seconds": 12.5,
                        },
                        "manifest_path": "<scratch>/handoff-second.json",
                    },
                ],
            },
            "path": "<scratch>/jobs/https.json",
            "saved_bytes_match": True,
            "sha256": "e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81946a43adc4789591e",
        },
        "mixed_nested": {
            "content": (
                "{\n"
                '  "fetch": {\n'
                '    "max_attempts": 3,\n'
                '    "max_object_bytes": 4096,\n'
                '    "max_source_bytes": 8192,\n'
                '    "retry_delay_seconds": 2,\n'
                '    "reuse_verified": true,\n'
                '    "timeout_seconds": 12.5\n'
                "  },\n"
                '  "load_only": false,\n'
                '  "max_source_age_days": null,\n'
                '  "object_root": "../../objects",\n'
                '  "output_root": "../../data",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "manifest_path": "../../handoff-first.json",\n'
                '      "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '      "registry_root": "../../registry-first",\n'
                '      "transport": "checkout"\n'
                "    },\n"
                "    {\n"
                '      "manifest_path": "../../handoff-second.json",\n'
                '      "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "transport": "https"\n'
                "    }\n"
                "  ]\n"
                "}\n"
            ),
            "loaded": {
                "load_only": False,
                "max_source_age_days": None,
                "object_root": "<scratch>/objects",
                "object_store": None,
                "output_root": "<scratch>/data",
                "sha256": "691e16bd42ca53e68d041c3837d62f47e53eb578b0ea5349fb35a40d9896f64e",
                "sources": [
                    {
                        "expected_manifest_sha256": (
                            "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09"
                        ),
                        "manifest_path": "<scratch>/handoff-first.json",
                        "registry_root": "<scratch>/registry-first",
                    },
                    {
                        "expected_manifest_sha256": (
                            "54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641"
                        ),
                        "fetch_options": {
                            "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "max_attempts": 3,
                            "max_object_bytes": 4096,
                            "max_total_bytes": 8192,
                            "repository": "DiogoRibeiro7/data",
                            "retry_delay_seconds": 2,
                            "reuse_verified": True,
                            "timeout_seconds": 12.5,
                        },
                        "manifest_path": "<scratch>/handoff-second.json",
                    },
                ],
            },
            "path": "<scratch>/jobs/nested/mixed.json",
            "saved_bytes_match": True,
            "sha256": "691e16bd42ca53e68d041c3837d62f47e53eb578b0ea5349fb35a40d9896f64e",
        },
        "refusals": {
            "existing": "RefreshJobError: Job destination already exists; choose a new file.",
            "fetch_settings_differ": (
                "RefreshJobError: A saved job requires shared HTTPS fetch settings."
            ),
            "inside_checkout": (
                "RefreshJobError: Job and destination paths must remain outside "
                "canonical checkouts."
            ),
            "no_sources": "RefreshJobError: Refresh job requires between 1 and 256 sources.",
            "no_store": (
                "RefreshJobError: Choose exactly one local object_root or S3 object_store."
            ),
            "stale": (
                "RefreshJobError: Cannot prepare a valid refresh job; check inputs and policies."
            ),
            "two_stores": (
                "RefreshJobError: Choose exactly one local object_root or S3 object_store."
            ),
        },
    },
    "load": {
        "changed": {
            "checksum": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "unhealthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '  "load_run_id": "0000000000000000000000000000000e",\n'
                '  "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '  "object_root": "<scratch>/objects",\n'
                '  "max_source_age_days": null,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 1,\n'
                '  "bytes_verified": 817,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 725,\n'
                '      "bytes_read": 725,\n'
                '      "observed_sha256": '
                '"67ec18ddaa353ed2cd8548431fa9fcea787e6821d5d9e9436df306399ac0ed89",\n'
                '      "integrity": "checksum_mismatch"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ]\n"
                "}"
            ),
            "documents": {
                "ons_pay_transform_00000000000000000000000000000017.json": (
                    "{\n"
                    '  "created_at": "2026-12-07T12:01:03+00:00",\n'
                    '  "duration_seconds": 3.0,\n'
                    '  "failure": {\n'
                    '    "error_type": "FileNotFoundError",\n'
                    '    "message": "Batch curation failed.",\n'
                    '    "phase": "curation",\n'
                    '    "source_index": 0\n'
                    "  },\n"
                    '  "input": {\n'
                    '    "expected_load_sha256": null,\n'
                    '    "load_audit_path": '
                    '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                    '000000e.json",\n'
                    '    "load_audit_sha256": "<sha256 of '
                    'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                    '    "load_job_sha256": '
                    '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                    '    "load_run_id": "0000000000000000000000000000000e"\n'
                    "  },\n"
                    '  "metrics": {\n'
                    '    "parquet_published": 0,\n'
                    '    "parquet_reused": 0,\n'
                    '    "rows_with_pay": 0,\n'
                    '    "rows_without_pay": 0,\n'
                    '    "source_rows": 0,\n'
                    '    "vintages_completed": 0\n'
                    "  },\n"
                    '  "model_version": 1,\n'
                    '  "pipeline_name": "ons_pay_transform",\n'
                    '  "run_id": "00000000000000000000000000000017",\n'
                    '  "schema_version": 1,\n'
                    '  "sources": [],\n'
                    '  "sources_planned": 2,\n'
                    '  "started_at": "2026-12-07T12:01:00+00:00",\n'
                    '  "status": "failed"\n'
                    "}\n"
                ),
            },
            "missing": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "unhealthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '  "load_run_id": "0000000000000000000000000000000e",\n'
                '  "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '  "object_root": "<scratch>/objects",\n'
                '  "max_source_age_days": null,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 1,\n'
                '  "bytes_verified": 817,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": null,\n'
                '      "bytes_read": 0,\n'
                '      "observed_sha256": null,\n'
                '      "integrity": "missing"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ]\n"
                "}"
            ),
            "monitor": {
                "json": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                    '    "source_sha256": '
                    '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                    "  },\n"
                    '  "status": "unhealthy",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "curation_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Pinned receipts/hashes match"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "table_contract",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Silver/Gold row, schema, and lineage checks passed"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "source_freshness",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 7,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No source-age SLA configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_rate",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 14.285714285714286,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No suppression-rate SLA configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "transform_audit_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 3,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Transformation audit log passed '
                    'schema/identity checks"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "last_batch",\n'
                    '      "state": "fail",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest ONS pay transformation batch failed"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "vintage_transform_success",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Selected vintage has a successful '
                    'transformation audit"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "transform_recency",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.9844444444444445,\n'
                    '      "threshold": 24.0,\n'
                    '      "detail": "Selected vintage transformed within SLA"\n'
                    "    }\n"
                    "  ],\n"
                    '  "metrics": {\n'
                    '    "curation_integrity": 1,\n'
                    '    "table_integrity": 1,\n'
                    '    "source_age_days": 7,\n'
                    '    "source_rows": 7,\n'
                    '    "rows_without_pay": 1,\n'
                    '    "missing_pay_percent": 14.285714285714286,\n'
                    '    "geography_year_rows": 5,\n'
                    '    "local_authority_yoy_rows": 6,\n'
                    '    "transform_audit_integrity": 1,\n'
                    '    "last_transform_batch_success": 0,\n'
                    '    "last_vintage_transform_age_hours": 0.9844444444444445\n'
                    "  },\n"
                    '  "latest_batch_run_id": "00000000000000000000000000000017",\n'
                    '  "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000014",\n'
                    '  "workflow": "transform"\n'
                    "}"
                ),
                "prometheus": (
                    "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                    "passed (1=yes).\n"
                    "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                    'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                    'ow="transform"} 0\n'
                    "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                    "the last completed monitoring evaluation.\n"
                    "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                    'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                    'y_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha25'
                    '6="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9'
                    '0fc",workflow="transform"} 1796648400\n'
                    "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                    "monitoring checks.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                    'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                    'mit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2c'
                    'f9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",'
                    'workflow="transform"} 1\n'
                    "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                    "monitoring checks, including unconfigured SLAs.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                    'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                    'mmit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2'
                    'cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"'
                    ',workflow="transform"} 2\n'
                    "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                    "and content hashes verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                    'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                    '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                    '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wor'
                    'kflow="transform"} 1\n'
                    "# HELP dpl_ons_pay_table_integrity All three curated table "
                    "schemas, rows and lineage verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_table_integrity gauge\n"
                    'dpl_ons_pay_table_integrity{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                    'ow="transform"} 1\n'
                    "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                    "retrieval in UTC calendar days.\n"
                    "# TYPE dpl_ons_pay_source_age_days gauge\n"
                    'dpl_ons_pay_source_age_days{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                    'ow="transform"} 7\n'
                    "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                    "# TYPE dpl_ons_pay_source_rows gauge\n"
                    'dpl_ons_pay_source_rows{model_version="1",registry_commit="bb0ed'
                    'aa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb825b'
                    'c24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workflow="'
                    'transform"} 7\n'
                    "# HELP dpl_ons_pay_rows_without_pay Number of source "
                    "observations lacking numeric pay.\n"
                    "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                    'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                    'bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4f'
                    'b825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workf'
                    'low="transform"} 1\n'
                    "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                    "observations without reported pay.\n"
                    "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                    'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                    't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                    'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wo'
                    'rkflow="transform"} 14.285714285714286\n'
                    "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                    "geography-year summary rows.\n"
                    "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                    'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                    't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                    'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wo'
                    'rkflow="transform"} 5\n'
                    "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                    "local-authority trend rows.\n"
                    "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                    'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                    'commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256='
                    '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                    'c",workflow="transform"} 6\n'
                    "# HELP dpl_ons_pay_last_transform_batch_success Latest ONS pay "
                    "transformation batch succeeded (1=yes).\n"
                    "# TYPE dpl_ons_pay_last_transform_batch_success gauge\n"
                    'dpl_ons_pay_last_transform_batch_success{model_version="1",regis'
                    'try_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha'
                    '256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957d'
                    'f90fc",workflow="transform"} 0\n'
                    "# HELP dpl_ons_pay_transform_audit_integrity Transformation "
                    "audit log and linked evidence are present and valid (1=yes).\n"
                    "# TYPE dpl_ons_pay_transform_audit_integrity gauge\n"
                    'dpl_ons_pay_transform_audit_integrity{model_version="1",registry'
                    '_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256'
                    '="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90'
                    'fc",workflow="transform"} 1\n'
                    "# HELP dpl_ons_pay_last_vintage_transform_age_hours Hours since "
                    "last successful transformation of this pinned vintage.\n"
                    "# TYPE dpl_ons_pay_last_vintage_transform_age_hours gauge\n"
                    'dpl_ons_pay_last_vintage_transform_age_hours{model_version="1",r'
                    'egistry_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source'
                    '_sha256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a'
                    '957df90fc",workflow="transform"} 0.9844444444444445\n'
                ),
            },
            "size": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "unhealthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '  "load_run_id": "0000000000000000000000000000000e",\n'
                '  "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '  "object_root": "<scratch>/objects",\n'
                '  "max_source_age_days": null,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 1,\n'
                '  "bytes_verified": 817,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 724,\n'
                '      "bytes_read": 0,\n'
                '      "observed_sha256": null,\n'
                '      "integrity": "size_mismatch"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ]\n"
                "}"
            ),
            "transform": (
                "TransformError: ONS transformation failed in curation; audit: "
                "<scratch>/data/manifests/ons_pay_transform_000000000000000000000"
                "00000000017.json"
            ),
            "transform_audits": [
                {
                    "completed_vintages": [
                        {
                            "model_version": 1,
                            "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                            "source_sha256": (
                                "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                            ),
                        },
                        {
                            "model_version": 1,
                            "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                            "source_sha256": (
                                "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                            ),
                        },
                    ],
                    "created_at": "datetime: 2026-12-07T12:00:48+00:00",
                    "run_id": "00000000000000000000000000000011",
                    "status": "success",
                },
                {
                    "completed_vintages": [
                        {
                            "model_version": 1,
                            "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                            "source_sha256": (
                                "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                            ),
                        },
                        {
                            "model_version": 1,
                            "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                            "source_sha256": (
                                "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                            ),
                        },
                    ],
                    "created_at": "datetime: 2026-12-07T12:00:56+00:00",
                    "run_id": "00000000000000000000000000000014",
                    "status": "success",
                },
                {
                    "completed_vintages": [],
                    "created_at": "datetime: 2026-12-07T12:01:03+00:00",
                    "run_id": "00000000000000000000000000000017",
                    "status": "failed",
                },
            ],
        },
        "documents": {
            "ons_pay_curation_00000000000000000000000000000012.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:45+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '    "ingestion_run_id": "0000000000000000000000000000000f",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "snapshot": "example-first",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/2cf9f4'
                "fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d"
                '9ad570552095c2e9dccd1b29bf00009e107a957df90fc/observations.parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                'f00009e107a957df90fc/observations.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                'd570552095c2e9dccd1b29bf00009e107a957df90fc/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/geography_year.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                "d570552095c2e9dccd1b29bf00009e107a957df90fc/local_authority_yoy."
                'parquet",\n'
                '      "rows": 6,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/local_authority_yoy.parquet>",\n'
                '      "status": "published"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 6,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 7\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000012",\n'
                '  "started_at": "2026-12-07T12:00:44+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_curation_00000000000000000000000000000013.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:47+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '    "ingestion_run_id": "00000000000000000000000000000010",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "snapshot": "example-second",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/95be84'
                "881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff85"
                '07517be21a5f37268dac993de9f9e0ae515a84c6d7e57/observations.parquet",\n'
                '      "rows": 8,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                '9f9e0ae515a84c6d7e57/observations.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                '517be21a5f37268dac993de9f9e0ae515a84c6d7e57/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/geography_year.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                "517be21a5f37268dac993de9f9e0ae515a84c6d7e57/local_authority_yoy."
                'parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/local_authority_yoy.parquet>",\n'
                '      "status": "published"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 7,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 8\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000013",\n'
                '  "started_at": "2026-12-07T12:00:46+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_curation_00000000000000000000000000000015.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:53+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '    "ingestion_run_id": "0000000000000000000000000000000f",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "snapshot": "example-first",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/2cf9f4'
                "fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d"
                '9ad570552095c2e9dccd1b29bf00009e107a957df90fc/observations.parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                'f00009e107a957df90fc/observations.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                'd570552095c2e9dccd1b29bf00009e107a957df90fc/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/geography_year.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                "d570552095c2e9dccd1b29bf00009e107a957df90fc/local_authority_yoy."
                'parquet",\n'
                '      "rows": 6,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/local_authority_yoy.parquet>",\n'
                '      "status": "reused"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 6,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 7\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000015",\n'
                '  "started_at": "2026-12-07T12:00:52+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_curation_00000000000000000000000000000016.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:55+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '    "ingestion_run_id": "00000000000000000000000000000010",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "snapshot": "example-second",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/95be84'
                "881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff85"
                '07517be21a5f37268dac993de9f9e0ae515a84c6d7e57/observations.parquet",\n'
                '      "rows": 8,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                '9f9e0ae515a84c6d7e57/observations.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                '517be21a5f37268dac993de9f9e0ae515a84c6d7e57/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/geography_year.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                "517be21a5f37268dac993de9f9e0ae515a84c6d7e57/local_authority_yoy."
                'parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/local_authority_yoy.parquet>",\n'
                '      "status": "reused"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 7,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 8\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000016",\n'
                '  "started_at": "2026-12-07T12:00:54+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_load_0000000000000000000000000000000e.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:36+00:00",\n'
                '  "duration_seconds": 6.0,\n'
                '  "failure": null,\n'
                '  "job_sha256": "0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68'
                'ab345aebec7edba7a",\n'
                '  "metrics": {\n'
                '    "bytes_verified": 1542,\n'
                '    "max_source_age_days_observed": 48,\n'
                '    "objects_published": 2,\n'
                '    "objects_reused": 0,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "pipeline_name": "ons_pay_load",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2026-12-07",\n'
                '    "max_source_age_days": 60\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000000e",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "bytes_verified": 725,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "manifest_path": "<scratch>/handoff-first.json",\n'
                '      "objects_published": 1,\n'
                '      "objects_reused": 0,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "bytes_verified": 817,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "manifest_path": "<scratch>/handoff-second.json",\n'
                '      "objects_published": 1,\n'
                '      "objects_reused": 0,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "started_at": "2026-12-07T12:00:30+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_transform_00000000000000000000000000000011.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:48+00:00",\n'
                '  "duration_seconds": 7.0,\n'
                '  "failure": null,\n'
                '  "input": {\n'
                '    "expected_load_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '    "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '    "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '    "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '    "load_run_id": "0000000000000000000000000000000e"\n'
                "  },\n"
                '  "metrics": {\n'
                '    "parquet_published": 6,\n'
                '    "parquet_reused": 0,\n'
                '    "rows_with_pay": 13,\n'
                '    "rows_without_pay": 2,\n'
                '    "source_rows": 15,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "pipeline_name": "ons_pay_transform",\n'
                '  "run_id": "00000000000000000000000000000011",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000012.json",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "parquet_published": 3,\n'
                '      "parquet_reused": 0,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "rows_with_pay": 6,\n'
                '      "rows_without_pay": 1,\n'
                '      "source_rows": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000013.json",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "parquet_published": 3,\n'
                '      "parquet_reused": 0,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "rows_with_pay": 7,\n'
                '      "rows_without_pay": 1,\n'
                '      "source_rows": 8,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "sources_planned": 2,\n'
                '  "started_at": "2026-12-07T12:00:41+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_transform_00000000000000000000000000000014.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:56+00:00",\n'
                '  "duration_seconds": 7.0,\n'
                '  "failure": null,\n'
                '  "input": {\n'
                '    "expected_load_sha256": null,\n'
                '    "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '    "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '    "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '    "load_run_id": "0000000000000000000000000000000e"\n'
                "  },\n"
                '  "metrics": {\n'
                '    "parquet_published": 0,\n'
                '    "parquet_reused": 6,\n'
                '    "rows_with_pay": 13,\n'
                '    "rows_without_pay": 2,\n'
                '    "source_rows": 15,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "pipeline_name": "ons_pay_transform",\n'
                '  "run_id": "00000000000000000000000000000014",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000015.json",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "parquet_published": 0,\n'
                '      "parquet_reused": 3,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "rows_with_pay": 6,\n'
                '      "rows_without_pay": 1,\n'
                '      "source_rows": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000016.json",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "parquet_published": 0,\n'
                '      "parquet_reused": 3,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "rows_with_pay": 7,\n'
                '      "rows_without_pay": 1,\n'
                '      "source_rows": 8,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "sources_planned": 2,\n'
                '  "started_at": "2026-12-07T12:00:49+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_0000000000000000000000000000000f.json": (
                "{\n"
                '  "bytes_verified": 725,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:33+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                'c/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00'
                '009e107a957df90fc",\n'
                '      "size_bytes": 725,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000000f",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-11-30",\n'
                '    "snapshot": "example-first",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:32+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_00000000000000000000000000000010.json": (
                "{\n"
                '  "bytes_verified": 817,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:35+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                '7/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "95be84881235cafff8507517be21a5f37268dac993de9f9'
                'e0ae515a84c6d7e57",\n'
                '      "size_bytes": 817,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000010",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-10-20",\n'
                '    "snapshot": "example-second",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:34+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
        },
        "job_status": (
            "{\n"
            '  "job_sha256": "0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68'
            'ab345aebec7edba7a",\n'
            '  "pipeline_name": "ons_pay_load",\n'
            '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
            '  "status": "success",\n'
            '  "matching_runs": 1,\n'
            '  "latest_run": {\n'
            '    "run_id": "0000000000000000000000000000000e",\n'
            '    "receipt_path": "<scratch>/data/manifests/ons_pay_load_00000'
            '00000000000000000000000000e.json",\n'
            '    "status": "success",\n'
            '    "started_at": "2026-12-07T12:00:30+00:00",\n'
            '    "completed_at": "2026-12-07T12:00:36+00:00",\n'
            '    "duration_seconds": 6.0,\n'
            '    "completed_sources": 2,\n'
            '    "total_sources": 2,\n'
            '    "failure_phase": null,\n'
            '    "failure_source_index": null\n'
            "  },\n"
            '  "latest_success": {\n'
            '    "run_id": "0000000000000000000000000000000e",\n'
            '    "receipt_path": "<scratch>/data/manifests/ons_pay_load_00000'
            '00000000000000000000000000e.json",\n'
            '    "status": "success",\n'
            '    "started_at": "2026-12-07T12:00:30+00:00",\n'
            '    "completed_at": "2026-12-07T12:00:36+00:00",\n'
            '    "duration_seconds": 6.0,\n'
            '    "completed_sources": 2,\n'
            '    "total_sources": 2,\n'
            '    "failure_phase": null,\n'
            '    "failure_source_index": null\n'
            "  },\n"
            '  "last_success_age_hours": 0.99,\n'
            '  "max_success_age_hours": 24.0,\n'
            '  "schema_version": 1\n'
            "}"
        ),
        "layout": [
            ".data.ons-pay-refresh.lock",
            ".objects.ons-pay-refresh.lock",
            "data/",
            "data/gold/",
            "data/gold/ons-gross-median-weekly-pay/",
            "data/gold/ons-gross-median-weekly-pay/v1/",
            "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/",
            (
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                "9e0ae515a84c6d7e57/"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                "9e0ae515a84c6d7e57/geography_year.parquet"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                "9e0ae515a84c6d7e57/local_authority_yoy.parquet"
            ),
            "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/",
            (
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                "0009e107a957df90fc/"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                "0009e107a957df90fc/geography_year.parquet"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                "0009e107a957df90fc/local_authority_yoy.parquet"
            ),
            "data/manifests/",
            "data/manifests/ons_pay_curation_00000000000000000000000000000012.json",
            "data/manifests/ons_pay_curation_00000000000000000000000000000013.json",
            "data/manifests/ons_pay_curation_00000000000000000000000000000015.json",
            "data/manifests/ons_pay_curation_00000000000000000000000000000016.json",
            "data/manifests/ons_pay_load_0000000000000000000000000000000e.json",
            "data/manifests/ons_pay_transform_00000000000000000000000000000011.json",
            "data/manifests/ons_pay_transform_00000000000000000000000000000014.json",
            "data/manifests/ons_pay_transform_00000000000000000000000000000017.json",
            "data/manifests/registry_handoff_ingestion_0000000000000000000000000000000f.json",
            "data/manifests/registry_handoff_ingestion_00000000000000000000000000000010.json",
            "data/silver/",
            "data/silver/ons-gross-median-weekly-pay/",
            "data/silver/ons-gross-median-weekly-pay/v1/",
            "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/",
            (
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                "9f9e0ae515a84c6d7e57/"
            ),
            (
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                "9f9e0ae515a84c6d7e57/observations.parquet"
            ),
            "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/",
            (
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                "f00009e107a957df90fc/"
            ),
            (
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                "f00009e107a957df90fc/observations.parquet"
            ),
            "data/staging/",
            "handoff-first.json",
            "handoff-second.json",
            "jobs/",
            "jobs/load.json",
            "objects/",
            "objects/canonical/",
            "objects/canonical/ons-gross-median-weekly-pay/",
            (
                "objects/canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/95be84881235cafff8"
                "507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/95be84881235cafff8"
                "507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/95be84881235cafff8"
                "507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-"
                "weekly-pay.csv"
            ),
            "registry-first/",
            "registry-first/datasets/",
            "registry-first/datasets/ons-gross-median-weekly-pay/",
            "registry-first/datasets/ons-gross-median-weekly-pay/raw/",
            "registry-first/datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",
            "registry-second/",
            "registry-second/datasets/",
            "registry-second/datasets/ons-gross-median-weekly-pay/",
            "registry-second/datasets/ons-gross-median-weekly-pay/raw/",
            "registry-second/datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",
        ],
        "load": {
            "receipt_path": (
                "<scratch>/data/manifests/ons_pay_load_0000000000000000000000000000000e.json"
            ),
            "run_id": "0000000000000000000000000000000e",
            "sources": [
                {
                    "bytes_verified": 725,
                    "ingestion_receipt_path": (
                        "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                        "0000000000000000000f.json"
                    ),
                    "manifest_path": "<scratch>/handoff-first.json",
                    "objects_published": 1,
                    "objects_reused": 0,
                    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                    "retrieved_at": "2026-11-30",
                    "source_age_days": 7,
                    "source_sha256": (
                        "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                    ),
                },
                {
                    "bytes_verified": 817,
                    "ingestion_receipt_path": (
                        "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                        "00000000000000000010.json"
                    ),
                    "manifest_path": "<scratch>/handoff-second.json",
                    "objects_published": 1,
                    "objects_reused": 0,
                    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                    "retrieved_at": "2026-10-20",
                    "source_age_days": 48,
                    "source_sha256": (
                        "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                    ),
                },
            ],
        },
        "monitor": {
            "json": (
                "{\n"
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "vintage": {\n'
                '    "model_version": 1,\n'
                '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "  },\n"
                '  "status": "healthy",\n'
                '  "checks": [\n'
                "    {\n"
                '      "name": "curation_integrity",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Pinned receipts/hashes match"\n'
                "    },\n"
                "    {\n"
                '      "name": "table_contract",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Silver/Gold row, schema, and lineage checks passed"\n'
                "    },\n"
                "    {\n"
                '      "name": "source_freshness",\n'
                '      "state": "pass",\n'
                '      "observed": 7,\n'
                '      "threshold": 30,\n'
                '      "detail": "Source retrieval age within SLA"\n'
                "    },\n"
                "    {\n"
                '      "name": "missing_pay_rate",\n'
                '      "state": "skipped",\n'
                '      "observed": 14.285714285714286,\n'
                '      "threshold": null,\n'
                '      "detail": "No suppression-rate SLA configured"\n'
                "    },\n"
                "    {\n"
                '      "name": "transform_audit_integrity",\n'
                '      "state": "pass",\n'
                '      "observed": 2,\n'
                '      "threshold": null,\n'
                '      "detail": "Transformation audit log passed '
                'schema/identity checks"\n'
                "    },\n"
                "    {\n"
                '      "name": "last_batch",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Latest transformation batch succeeded"\n'
                "    },\n"
                "    {\n"
                '      "name": "vintage_transform_success",\n'
                '      "state": "pass",\n'
                '      "observed": 1,\n'
                '      "threshold": 1,\n'
                '      "detail": "Selected vintage has a successful '
                'transformation audit"\n'
                "    },\n"
                "    {\n"
                '      "name": "transform_recency",\n'
                '      "state": "pass",\n'
                '      "observed": 0.9844444444444445,\n'
                '      "threshold": 24.0,\n'
                '      "detail": "Selected vintage transformed within SLA"\n'
                "    }\n"
                "  ],\n"
                '  "metrics": {\n'
                '    "curation_integrity": 1,\n'
                '    "table_integrity": 1,\n'
                '    "source_age_days": 7,\n'
                '    "source_rows": 7,\n'
                '    "rows_without_pay": 1,\n'
                '    "missing_pay_percent": 14.285714285714286,\n'
                '    "geography_year_rows": 5,\n'
                '    "local_authority_yoy_rows": 6,\n'
                '    "transform_audit_integrity": 1,\n'
                '    "last_transform_batch_success": 1,\n'
                '    "last_vintage_transform_age_hours": 0.9844444444444445\n'
                "  },\n"
                '  "latest_batch_run_id": "00000000000000000000000000000014",\n'
                '  "latest_vintage_success_run_id": '
                '"00000000000000000000000000000014",\n'
                '  "workflow": "transform"\n'
                "}"
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                "passed (1=yes).\n"
                "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                'ow="transform"} 1\n'
                "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                "the last completed monitoring evaluation.\n"
                "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                'y_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha25'
                '6="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9'
                '0fc",workflow="transform"} 1796648400\n'
                "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                "monitoring checks.\n"
                "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                'mit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2c'
                'f9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",'
                'workflow="transform"} 0\n'
                "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                "monitoring checks, including unconfigured SLAs.\n"
                "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                'mmit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2'
                'cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"'
                ',workflow="transform"} 1\n'
                "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                "and content hashes verified (1=yes).\n"
                "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wor'
                'kflow="transform"} 1\n'
                "# HELP dpl_ons_pay_table_integrity All three curated table "
                "schemas, rows and lineage verified (1=yes).\n"
                "# TYPE dpl_ons_pay_table_integrity gauge\n"
                'dpl_ons_pay_table_integrity{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                'ow="transform"} 1\n'
                "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                "retrieval in UTC calendar days.\n"
                "# TYPE dpl_ons_pay_source_age_days gauge\n"
                'dpl_ons_pay_source_age_days{model_version="1",registry_commit="b'
                'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workfl'
                'ow="transform"} 7\n'
                "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                "# TYPE dpl_ons_pay_source_rows gauge\n"
                'dpl_ons_pay_source_rows{model_version="1",registry_commit="bb0ed'
                'aa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb825b'
                'c24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workflow="'
                'transform"} 7\n'
                "# HELP dpl_ons_pay_rows_without_pay Number of source "
                "observations lacking numeric pay.\n"
                "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                'bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4f'
                'b825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",workf'
                'low="transform"} 1\n'
                "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                "observations without reported pay.\n"
                "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wo'
                'rkflow="transform"} 14.285714285714286\n'
                "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                "geography-year summary rows.\n"
                "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",wo'
                'rkflow="transform"} 5\n'
                "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                "local-authority trend rows.\n"
                "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                'commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256='
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                'c",workflow="transform"} 6\n'
                "# HELP dpl_ons_pay_last_transform_batch_success Latest ONS pay "
                "transformation batch succeeded (1=yes).\n"
                "# TYPE dpl_ons_pay_last_transform_batch_success gauge\n"
                'dpl_ons_pay_last_transform_batch_success{model_version="1",regis'
                'try_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha'
                '256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957d'
                'f90fc",workflow="transform"} 1\n'
                "# HELP dpl_ons_pay_transform_audit_integrity Transformation "
                "audit log and linked evidence are present and valid (1=yes).\n"
                "# TYPE dpl_ons_pay_transform_audit_integrity gauge\n"
                'dpl_ons_pay_transform_audit_integrity{model_version="1",registry'
                '_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256'
                '="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90'
                'fc",workflow="transform"} 1\n'
                "# HELP dpl_ons_pay_last_vintage_transform_age_hours Hours since "
                "last successful transformation of this pinned vintage.\n"
                "# TYPE dpl_ons_pay_last_vintage_transform_age_hours gauge\n"
                'dpl_ons_pay_last_vintage_transform_age_hours{model_version="1",r'
                'egistry_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source'
                '_sha256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a'
                '957df90fc",workflow="transform"} 0.9844444444444445\n'
            ),
        },
        "plan": {
            "load_audit_path": (
                "<scratch>/data/manifests/ons_pay_load_0000000000000000000000000000000e.json"
            ),
            "load_audit_sha256": (
                "<sha256 of data/manifests/ons_pay_load_0000000000000000000000000000000e.json>"
            ),
            "load_job_sha256": "0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",
            "load_run_id": "0000000000000000000000000000000e",
            "sources": [
                {
                    "receipt_path": (
                        "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                        "0000000000000000000f.json"
                    ),
                    "receipt_sha256": (
                        "<sha256 of data/manifests/registry_handoff_ingestion_00000000000"
                        "00000000000000000000f.json>"
                    ),
                    "source": {
                        "citation": "Example publisher, Example weekly pay (2026)",
                        "license_name": "CC0-1.0",
                        "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
                        "manifest_sha256": (
                            "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09"
                        ),
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "run_id": "0000000000000000000000000000000f",
                        "size_bytes": 725,
                        "source": {
                            "publisher": "Example publisher",
                            "retrieved_at": "2026-11-30",
                            "snapshot": "example-first",
                            "url": "https://example.org/weekly-pay",
                        },
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                        "source_uri": (
                            "https://raw.githubusercontent.com/DiogoRibeiro7/data/bb0edaa08c9"
                            "f7569c721c5b36cfd79fa8520ef4b/datasets/ons-gross-median-weekly-p"
                            "ay/raw/gross-median-weekly-pay.csv"
                        ),
                        "storage_key": (
                            "canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad5705"
                            "52095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-pay.csv"
                        ),
                    },
                },
                {
                    "receipt_path": (
                        "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                        "00000000000000000010.json"
                    ),
                    "receipt_sha256": (
                        "<sha256 of data/manifests/registry_handoff_ingestion_00000000000"
                        "000000000000000000010.json>"
                    ),
                    "source": {
                        "citation": "Example publisher, Example weekly pay (2026)",
                        "license_name": "CC0-1.0",
                        "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
                        "manifest_sha256": (
                            "54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641"
                        ),
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "run_id": "00000000000000000000000000000010",
                        "size_bytes": 817,
                        "source": {
                            "publisher": "Example publisher",
                            "retrieved_at": "2026-10-20",
                            "snapshot": "example-second",
                            "url": "https://example.org/weekly-pay",
                        },
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                        "source_uri": (
                            "https://raw.githubusercontent.com/DiogoRibeiro7/data/1f03b672178"
                            "c89c79889781eba96440e8fa6f2ea/datasets/ons-gross-median-weekly-p"
                            "ay/raw/gross-median-weekly-pay.csv"
                        ),
                        "storage_key": (
                            "canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517be"
                            "21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-pay.csv"
                        ),
                    },
                },
            ],
        },
        "transform_audits": [
            {
                "completed_vintages": [
                    {
                        "model_version": 1,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                    {
                        "model_version": 1,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                ],
                "created_at": "datetime: 2026-12-07T12:00:48+00:00",
                "run_id": "00000000000000000000000000000011",
                "status": "success",
            },
            {
                "completed_vintages": [
                    {
                        "model_version": 1,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                    {
                        "model_version": 1,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                ],
                "created_at": "datetime: 2026-12-07T12:00:56+00:00",
                "run_id": "00000000000000000000000000000014",
                "status": "success",
            },
        ],
        "transformed": [
            {
                "receipt_path": (
                    "<scratch>/data/manifests/ons_pay_transform_000000000000000000000"
                    "00000000011.json"
                ),
                "run_id": "00000000000000000000000000000011",
            },
            {
                "receipt_path": (
                    "<scratch>/data/manifests/ons_pay_transform_000000000000000000000"
                    "00000000014.json"
                ),
                "run_id": "00000000000000000000000000000014",
            },
        ],
        "verification": {
            "budget": "LoadVerificationError: Expected raw bytes exceed the verification limits.",
            "healthy": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "healthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '  "load_run_id": "0000000000000000000000000000000e",\n'
                '  "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '  "object_root": "<scratch>/objects",\n'
                '  "max_source_age_days": 60,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 2,\n'
                '  "bytes_verified": 1542,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": true,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 725,\n'
                '      "bytes_read": 725,\n'
                '      "observed_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "integrity": "verified"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": true,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ]\n"
                "}"
            ),
            "other_digest": (
                "LoadVerificationError: Cannot validate verification arguments or load evidence."
            ),
            "stale": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "unhealthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '000000e.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_0000000000000000000000000000000e.json>",\n'
                '  "load_run_id": "0000000000000000000000000000000e",\n'
                '  "load_job_sha256": '
                '"0d872d218a29d7d13a87df944b773c8683b2a60f1c98c68ab345aebec7edba7a",\n'
                '  "object_root": "<scratch>/objects",\n'
                '  "max_source_age_days": 10,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 2,\n'
                '  "bytes_verified": 1542,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000f.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000000f.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": true,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 725,\n'
                '      "bytes_read": 725,\n'
                '      "observed_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "integrity": "verified"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000010.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000010.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": false,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ]\n"
                "}"
            ),
            "two_stores": "LoadVerificationError: Select exactly one local or S3 object store.",
        },
    },
    "refresh": {
        "after_failures": {
            "job_status": (
                "{\n"
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "status": "failed",\n'
                '  "matching_runs": 3,\n'
                '  "latest_run": {\n'
                '    "run_id": "0000000000000000000000000000000b",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '00000000000000000000000000000b.json",\n'
                '    "status": "failed",\n'
                '    "started_at": "2026-12-07T12:00:22+00:00",\n'
                '    "completed_at": "2026-12-07T12:00:24+00:00",\n'
                '    "duration_seconds": 2.0,\n'
                '    "completed_sources": 0,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": "preflight",\n'
                '    "failure_source_index": 0\n'
                "  },\n"
                '  "latest_success": {\n'
                '    "run_id": "00000000000000000000000000000006",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '000000000000000000000000000006.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:00:11+00:00",\n'
                '    "completed_at": "2026-12-07T12:00:21+00:00",\n'
                '    "duration_seconds": 10.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "last_success_age_hours": 0.9941666666666666,\n'
                '  "max_success_age_hours": 24.0,\n'
                '  "schema_version": 1\n'
                "}"
            ),
            "monitor": {
                "json": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                    '    "source_sha256": '
                    '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                    "  },\n"
                    '  "status": "unhealthy",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "curation_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Pinned receipts/hashes match"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "table_contract",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Silver/Gold row, schema, and lineage checks passed"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "source_freshness",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 7,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No source-age SLA configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_rate",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 14.285714285714286,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No suppression-rate SLA configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_audit_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 4,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Refresh audit log passed schema/identity checks"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "last_batch",\n'
                    '      "state": "fail",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest ONS pay refresh batch failed"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "vintage_refresh_success",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Selected vintage has a successful refresh audit"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_recency",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.9941666666666666,\n'
                    '      "threshold": 24.0,\n'
                    '      "detail": "Selected vintage refreshed within SLA"\n'
                    "    }\n"
                    "  ],\n"
                    '  "metrics": {\n'
                    '    "curation_integrity": 1,\n'
                    '    "table_integrity": 1,\n'
                    '    "source_age_days": 7,\n'
                    '    "source_rows": 7,\n'
                    '    "rows_without_pay": 1,\n'
                    '    "missing_pay_percent": 14.285714285714286,\n'
                    '    "geography_year_rows": 5,\n'
                    '    "local_authority_yoy_rows": 6,\n'
                    '    "refresh_audit_integrity": 1,\n'
                    '    "last_batch_success": 0,\n'
                    '    "last_vintage_refresh_age_hours": 0.9941666666666666\n'
                    "  },\n"
                    '  "latest_batch_run_id": "0000000000000000000000000000000c",\n'
                    '  "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000006"\n'
                    "}"
                ),
                "prometheus": (
                    "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                    "passed (1=yes).\n"
                    "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                    'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 0\n'
                    "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                    "the last completed monitoring evaluation.\n"
                    "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                    'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                    'y_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha25'
                    '6="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9'
                    '0fc"} 1796648400\n'
                    "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                    "monitoring checks.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                    'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                    'mit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2c'
                    'f9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                    "monitoring checks, including unconfigured SLAs.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                    'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                    'mmit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2'
                    'cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 2\n'
                    "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                    "and content hashes verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                    'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                    '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                    '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_table_integrity All three curated table "
                    "schemas, rows and lineage verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_table_integrity gauge\n"
                    'dpl_ons_pay_table_integrity{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                    "retrieval in UTC calendar days.\n"
                    "# TYPE dpl_ons_pay_source_age_days gauge\n"
                    'dpl_ons_pay_source_age_days{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 7\n'
                    "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                    "# TYPE dpl_ons_pay_source_rows gauge\n"
                    'dpl_ons_pay_source_rows{model_version="1",registry_commit="bb0ed'
                    'aa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb825b'
                    'c24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 7\n'
                    "# HELP dpl_ons_pay_rows_without_pay Number of source "
                    "observations lacking numeric pay.\n"
                    "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                    'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                    'bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4f'
                    'b825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                    "observations without reported pay.\n"
                    "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                    'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                    't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                    'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} '
                    "14.285714285714286\n"
                    "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                    "geography-year summary rows.\n"
                    "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                    'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                    't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                    'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 5\n'
                    "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                    "local-authority trend rows.\n"
                    "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                    'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                    'commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256='
                    '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                    'c"} 6\n'
                    "# HELP dpl_ons_pay_refresh_audit_integrity Refresh audit log is "
                    "present and valid (1=yes).\n"
                    "# TYPE dpl_ons_pay_refresh_audit_integrity gauge\n"
                    'dpl_ons_pay_refresh_audit_integrity{model_version="1",registry_c'
                    'ommit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="'
                    '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_last_batch_success Latest ONS pay refresh "
                    "batch succeeded (1=yes).\n"
                    "# TYPE dpl_ons_pay_last_batch_success gauge\n"
                    'dpl_ons_pay_last_batch_success{model_version="1",registry_commit'
                    '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                    '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 0\n'
                    "# HELP dpl_ons_pay_last_vintage_refresh_age_hours Hours since "
                    "last successful refresh of this pinned vintage.\n"
                    "# TYPE dpl_ons_pay_last_vintage_refresh_age_hours gauge\n"
                    'dpl_ons_pay_last_vintage_refresh_age_hours{model_version="1",reg'
                    'istry_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_s'
                    'ha256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a95'
                    '7df90fc"} 0.9941666666666666\n'
                ),
            },
        },
        "catalog": {
            "area_trend": {
                "rows": [
                    {
                        "area_code": "A001",
                        "area_name": "Area A",
                        "pay_year": 2024,
                        "previous_weekly_pay_gbp": 110.0,
                        "previous_year": 2023,
                        "reference_date": "date: 2024-04-01",
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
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
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                        "status_code": None,
                        "weekly_pay_gbp": 130.0,
                        "yoy_nominal_pct": None,
                    },
                ],
                "total": 3,
            },
            "geography_year": {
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
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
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
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 225.5,
                        "median_area_weekly_pay_gbp": 225.5,
                        "min_area_weekly_pay_gbp": 225.5,
                        "pay_year": 2024,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                    {
                        "areas_total": 2,
                        "areas_with_pay": 2,
                        "areas_without_pay": 0,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 231.0,
                        "median_area_weekly_pay_gbp": 180.5,
                        "min_area_weekly_pay_gbp": 130.0,
                        "pay_year": 2025,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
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
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                ],
                "total": 5,
            },
            "geography_year_filtered": {
                "rows": [
                    {
                        "areas_total": 2,
                        "areas_with_pay": 1,
                        "areas_without_pay": 1,
                        "geography": "Local Authority District",
                        "max_area_weekly_pay_gbp": 220.0,
                        "median_area_weekly_pay_gbp": 220.0,
                        "min_area_weekly_pay_gbp": 220.0,
                        "pay_year": 2024,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                ],
                "total": 1,
            },
            "tables": [
                "ok",
                "ok",
            ],
            "unknown": "VintageNotFound: the requested pinned ONS pay vintage was not curated",
            "vintages": [
                {
                    "artifacts": {
                        "geography_year": {
                            "path": (
                                "<scratch>/data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c8"
                                "9c79889781eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268"
                                "dac993de9f9e0ae515a84c6d7e57/geography_year.parquet"
                            ),
                            "rows": 5,
                            "sha256": (
                                "<sha256 of data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c"
                                "89c79889781eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f3726"
                                "8dac993de9f9e0ae515a84c6d7e57/geography_year.parquet>"
                            ),
                        },
                        "local_authority_yoy": {
                            "path": (
                                "<scratch>/data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c8"
                                "9c79889781eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268"
                                "dac993de9f9e0ae515a84c6d7e57/local_authority_yoy.parquet"
                            ),
                            "rows": 7,
                            "sha256": (
                                "<sha256 of data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c"
                                "89c79889781eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f3726"
                                "8dac993de9f9e0ae515a84c6d7e57/local_authority_yoy.parquet>"
                            ),
                        },
                        "observations": {
                            "path": (
                                "<scratch>/data/silver/ons-gross-median-weekly-pay/v1/1f03b672178"
                                "c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f372"
                                "68dac993de9f9e0ae515a84c6d7e57/observations.parquet"
                            ),
                            "rows": 8,
                            "sha256": (
                                "<sha256 of data/silver/ons-gross-median-weekly-pay/v1/1f03b67217"
                                "8c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37"
                                "268dac993de9f9e0ae515a84c6d7e57/observations.parquet>"
                            ),
                        },
                    },
                    "citation": "Example publisher, Example weekly pay (2026)",
                    "key": {
                        "model_version": 1,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                    "license_name": "CC0-1.0",
                    "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
                    "manifest_sha256": (
                        "54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641"
                    ),
                    "rows_with_pay": 7,
                    "rows_without_pay": 1,
                    "source_publisher": "Example publisher",
                    "source_retrieved_at": "2026-10-20",
                    "source_rows": 8,
                    "source_snapshot": "example-second",
                    "source_url": "https://example.org/weekly-pay",
                },
                {
                    "artifacts": {
                        "geography_year": {
                            "path": (
                                "<scratch>/data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7"
                                "569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9d"
                                "ccd1b29bf00009e107a957df90fc/geography_year.parquet"
                            ),
                            "rows": 5,
                            "sha256": (
                                "<sha256 of data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f"
                                "7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9"
                                "dccd1b29bf00009e107a957df90fc/geography_year.parquet>"
                            ),
                        },
                        "local_authority_yoy": {
                            "path": (
                                "<scratch>/data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7"
                                "569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9d"
                                "ccd1b29bf00009e107a957df90fc/local_authority_yoy.parquet"
                            ),
                            "rows": 6,
                            "sha256": (
                                "<sha256 of data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f"
                                "7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9"
                                "dccd1b29bf00009e107a957df90fc/local_authority_yoy.parquet>"
                            ),
                        },
                        "observations": {
                            "path": (
                                "<scratch>/data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9"
                                "f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e"
                                "9dccd1b29bf00009e107a957df90fc/observations.parquet"
                            ),
                            "rows": 7,
                            "sha256": (
                                "<sha256 of data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c"
                                "9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2"
                                "e9dccd1b29bf00009e107a957df90fc/observations.parquet>"
                            ),
                        },
                    },
                    "citation": "Example publisher, Example weekly pay (2026)",
                    "key": {
                        "model_version": 1,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                    "license_name": "CC0-1.0",
                    "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
                    "manifest_sha256": (
                        "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09"
                    ),
                    "rows_with_pay": 6,
                    "rows_without_pay": 1,
                    "source_publisher": "Example publisher",
                    "source_retrieved_at": "2026-11-30",
                    "source_rows": 7,
                    "source_snapshot": "example-first",
                    "source_url": "https://example.org/weekly-pay",
                },
            ],
        },
        "documents": {
            "ons_pay_curation_00000000000000000000000000000003.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:05+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000002.json>",\n'
                '    "ingestion_run_id": "00000000000000000000000000000002",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "snapshot": "example-first",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/2cf9f4'
                "fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d"
                '9ad570552095c2e9dccd1b29bf00009e107a957df90fc/observations.parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                'f00009e107a957df90fc/observations.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                'd570552095c2e9dccd1b29bf00009e107a957df90fc/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/geography_year.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                "d570552095c2e9dccd1b29bf00009e107a957df90fc/local_authority_yoy."
                'parquet",\n'
                '      "rows": 6,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/local_authority_yoy.parquet>",\n'
                '      "status": "published"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 6,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 7\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000003",\n'
                '  "started_at": "2026-12-07T12:00:04+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_curation_00000000000000000000000000000005.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:09+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000004.json>",\n'
                '    "ingestion_run_id": "00000000000000000000000000000004",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "snapshot": "example-second",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/95be84'
                "881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff85"
                '07517be21a5f37268dac993de9f9e0ae515a84c6d7e57/observations.parquet",\n'
                '      "rows": 8,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                '9f9e0ae515a84c6d7e57/observations.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                '517be21a5f37268dac993de9f9e0ae515a84c6d7e57/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/geography_year.parquet>",\n'
                '      "status": "published"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                "517be21a5f37268dac993de9f9e0ae515a84c6d7e57/local_authority_yoy."
                'parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/local_authority_yoy.parquet>",\n'
                '      "status": "published"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 7,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 8\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000005",\n'
                '  "started_at": "2026-12-07T12:00:08+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_curation_00000000000000000000000000000008.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:16+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000007.json>",\n'
                '    "ingestion_run_id": "00000000000000000000000000000007",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "snapshot": "example-first",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/2cf9f4'
                "fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d"
                '9ad570552095c2e9dccd1b29bf00009e107a957df90fc/observations.parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                'f00009e107a957df90fc/observations.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                'd570552095c2e9dccd1b29bf00009e107a957df90fc/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/geography_year.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9a"
                "d570552095c2e9dccd1b29bf00009e107a957df90fc/local_authority_yoy."
                'parquet",\n'
                '      "rows": 6,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                '0009e107a957df90fc/local_authority_yoy.parquet>",\n'
                '      "status": "reused"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 6,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 7\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000008",\n'
                '  "started_at": "2026-12-07T12:00:15+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_curation_0000000000000000000000000000000a.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:20+00:00",\n'
                '  "duration_seconds": 1.0,\n'
                '  "input": {\n'
                '    "citation": "Example publisher, Example weekly pay (2026)",\n'
                '    "dataset_id": "ons-gross-median-weekly-pay",\n'
                '    "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000009.json>",\n'
                '    "ingestion_run_id": "00000000000000000000000000000009",\n'
                '    "license_name": "CC0-1.0",\n'
                '    "license_url": "https://creativecommons.org/publicdomain/zer'
                'o/1.0/",\n'
                '    "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "registry_repository": "DiogoRibeiro7/data",\n'
                '    "source": {\n'
                '      "publisher": "Example publisher",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "snapshot": "example-second",\n'
                '      "url": "https://example.org/weekly-pay"\n'
                "    },\n"
                '    "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '    "source_uri": "https://raw.githubusercontent.com/DiogoRibeir'
                "o7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-gr"
                'oss-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '    "storage_key": "canonical/ons-gross-median-weekly-pay/95be84'
                "881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/g"
                'ross-median-weekly-pay.csv"\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "outputs": [\n'
                "    {\n"
                '      "layer": "silver",\n'
                '      "path": "<scratch>/data/silver/ons-gross-median-weekly-pay'
                "/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff85"
                '07517be21a5f37268dac993de9f9e0ae515a84c6d7e57/observations.parquet",\n'
                '      "rows": 8,\n'
                '      "sha256": "<sha256 of '
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                '9f9e0ae515a84c6d7e57/observations.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                '517be21a5f37268dac993de9f9e0ae515a84c6d7e57/geography_year.parquet",\n'
                '      "rows": 5,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/geography_year.parquet>",\n'
                '      "status": "reused"\n'
                "    },\n"
                "    {\n"
                '      "layer": "gold",\n'
                '      "path": "<scratch>/data/gold/ons-gross-median-weekly-pay/v'
                "1/1f03b672178c89c79889781eba96440e8fa6f2ea/95be84881235cafff8507"
                "517be21a5f37268dac993de9f9e0ae515a84c6d7e57/local_authority_yoy."
                'parquet",\n'
                '      "rows": 7,\n'
                '      "sha256": "<sha256 of '
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                '9e0ae515a84c6d7e57/local_authority_yoy.parquet>",\n'
                '      "status": "reused"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "ons_pay_curation",\n'
                '  "quality": {\n'
                '    "invalid_confidence_interval": 0,\n'
                '    "invalid_duplicate_area_year": 0,\n'
                '    "invalid_identity": 0,\n'
                '    "invalid_measure": 0,\n'
                '    "invalid_negative": 0,\n'
                '    "invalid_number": 0,\n'
                '    "invalid_period": 0,\n'
                '    "invalid_suppression": 0,\n'
                '    "rows_with_confidence_interval": 3,\n'
                '    "rows_with_pay": 7,\n'
                '    "rows_without_pay": 1,\n'
                '    "source_rows": 8\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000000a",\n'
                '  "started_at": "2026-12-07T12:00:19+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_refresh_00000000000000000000000000000001.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:10+00:00",\n'
                '  "duration_seconds": 10.0,\n'
                '  "failure": null,\n'
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "metrics": {\n'
                '    "bytes_verified": 1542,\n'
                '    "max_source_age_days_observed": 48,\n'
                '    "objects_published": 2,\n'
                '    "objects_reused": 0,\n'
                '    "parquet_published": 6,\n'
                '    "parquet_reused": 0,\n'
                '    "rows_with_pay": 13,\n'
                '    "rows_without_pay": 2,\n'
                '    "source_rows": 15,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2026-12-07",\n'
                '    "max_source_age_days": 60\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000001",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "bytes_verified": 725,\n'
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000003.json",\n'
                '      "geography_year_rows": 5,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000002.json",\n'
                '      "local_authority_yoy_rows": 6,\n'
                '      "manifest_path": "<scratch>/handoff-first.json",\n'
                '      "objects_published": 1,\n'
                '      "objects_reused": 0,\n'
                '      "parquet_published": 3,\n'
                '      "parquet_reused": 0,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "rows_with_pay": 6,\n'
                '      "rows_without_pay": 1,\n'
                '      "silver_rows": 7,\n'
                '      "source_age_days": 7,\n'
                '      "source_rows": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "bytes_verified": 817,\n'
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000005.json",\n'
                '      "geography_year_rows": 5,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000004.json",\n'
                '      "local_authority_yoy_rows": 7,\n'
                '      "manifest_path": "<scratch>/handoff-second.json",\n'
                '      "objects_published": 1,\n'
                '      "objects_reused": 0,\n'
                '      "parquet_published": 3,\n'
                '      "parquet_reused": 0,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "rows_with_pay": 7,\n'
                '      "rows_without_pay": 1,\n'
                '      "silver_rows": 8,\n'
                '      "source_age_days": 48,\n'
                '      "source_rows": 8,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "started_at": "2026-12-07T12:00:00+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_refresh_00000000000000000000000000000006.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:21+00:00",\n'
                '  "duration_seconds": 10.0,\n'
                '  "failure": null,\n'
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "metrics": {\n'
                '    "bytes_verified": 1542,\n'
                '    "max_source_age_days_observed": 48,\n'
                '    "objects_published": 0,\n'
                '    "objects_reused": 2,\n'
                '    "parquet_published": 0,\n'
                '    "parquet_reused": 6,\n'
                '    "rows_with_pay": 13,\n'
                '    "rows_without_pay": 2,\n'
                '    "source_rows": 15,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2026-12-07",\n'
                '    "max_source_age_days": 60\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000006",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "bytes_verified": 725,\n'
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '00000000008.json",\n'
                '      "geography_year_rows": 5,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000007.json",\n'
                '      "local_authority_yoy_rows": 6,\n'
                '      "manifest_path": "<scratch>/handoff-first.json",\n'
                '      "objects_published": 0,\n'
                '      "objects_reused": 1,\n'
                '      "parquet_published": 0,\n'
                '      "parquet_reused": 3,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "rows_with_pay": 6,\n'
                '      "rows_without_pay": 1,\n'
                '      "silver_rows": 7,\n'
                '      "source_age_days": 7,\n'
                '      "source_rows": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "bytes_verified": 817,\n'
                '      "curation_receipt_path": '
                '"<scratch>/data/manifests/ons_pay_curation_000000000000000000000'
                '0000000000a.json",\n'
                '      "geography_year_rows": 5,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000009.json",\n'
                '      "local_authority_yoy_rows": 7,\n'
                '      "manifest_path": "<scratch>/handoff-second.json",\n'
                '      "objects_published": 0,\n'
                '      "objects_reused": 1,\n'
                '      "parquet_published": 0,\n'
                '      "parquet_reused": 3,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "rows_with_pay": 7,\n'
                '      "rows_without_pay": 1,\n'
                '      "silver_rows": 8,\n'
                '      "source_age_days": 48,\n'
                '      "source_rows": 8,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "started_at": "2026-12-07T12:00:11+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_00000000000000000000000000000002.json": (
                "{\n"
                '  "bytes_verified": 725,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:03+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                'c/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00'
                '009e107a957df90fc",\n'
                '      "size_bytes": 725,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000002",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-11-30",\n'
                '    "snapshot": "example-first",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:02+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_00000000000000000000000000000004.json": (
                "{\n"
                '  "bytes_verified": 817,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:07+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                '7/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "95be84881235cafff8507517be21a5f37268dac993de9f9'
                'e0ae515a84c6d7e57",\n'
                '      "size_bytes": 817,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000004",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-10-20",\n'
                '    "snapshot": "example-second",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:06+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_00000000000000000000000000000007.json": (
                "{\n"
                '  "bytes_verified": 725,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:14+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 0,\n'
                '  "files_reused": 1,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                'c/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00'
                '009e107a957df90fc",\n'
                '      "size_bytes": 725,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "reused",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000007",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-11-30",\n'
                '    "snapshot": "example-first",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:13+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_00000000000000000000000000000009.json": (
                "{\n"
                '  "bytes_verified": 817,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:18+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 0,\n'
                '  "files_reused": 1,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                '7/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "95be84881235cafff8507517be21a5f37268dac993de9f9'
                'e0ae515a84c6d7e57",\n'
                '      "size_bytes": 817,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "reused",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000009",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-10-20",\n'
                '    "snapshot": "example-second",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:17+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
        },
        "failure_documents": {
            "ons_pay_refresh_0000000000000000000000000000000b.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:24+00:00",\n'
                '  "duration_seconds": 2.0,\n'
                '  "failure": {\n'
                '    "error_type": "RefreshError",\n'
                '    "message": "Source preflight failed.",\n'
                '    "phase": "preflight",\n'
                '    "source_index": 0\n'
                "  },\n"
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "metrics": {\n'
                '    "bytes_verified": 0,\n'
                '    "max_source_age_days_observed": 0,\n'
                '    "objects_published": 0,\n'
                '    "objects_reused": 0,\n'
                '    "parquet_published": 0,\n'
                '    "parquet_reused": 0,\n'
                '    "rows_with_pay": 0,\n'
                '    "rows_without_pay": 0,\n'
                '    "source_rows": 0,\n'
                '    "vintages_completed": 0\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2027-02-01",\n'
                '    "max_source_age_days": 60\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000000b",\n'
                '  "schema_version": 1,\n'
                '  "sources": [],\n'
                '  "started_at": "2026-12-07T12:00:22+00:00",\n'
                '  "status": "failed"\n'
                "}\n"
            ),
            "ons_pay_refresh_0000000000000000000000000000000c.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:00:29+00:00",\n'
                '  "duration_seconds": 4.0,\n'
                '  "failure": {\n'
                '    "error_type": "CurationError",\n'
                '    "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000000d.json",\n'
                '    "message": "Source curation failed.",\n'
                '    "phase": "curation",\n'
                '    "source_index": 0\n'
                "  },\n"
                '  "metrics": {\n'
                '    "bytes_verified": 0,\n'
                '    "max_source_age_days_observed": 0,\n'
                '    "objects_published": 0,\n'
                '    "objects_reused": 0,\n'
                '    "parquet_published": 0,\n'
                '    "parquet_reused": 0,\n'
                '    "rows_with_pay": 0,\n'
                '    "rows_without_pay": 0,\n'
                '    "source_rows": 0,\n'
                '    "vintages_completed": 0\n'
                "  },\n"
                '  "model_version": 1,\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2026-12-07",\n'
                '    "max_source_age_days": 60\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000000c",\n'
                '  "schema_version": 1,\n'
                '  "sources": [],\n'
                '  "started_at": "2026-12-07T12:00:25+00:00",\n'
                '  "status": "failed"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_0000000000000000000000000000000d.json": (
                "{\n"
                '  "bytes_verified": 719,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:00:28+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"bcc946837ee6d7fdaf2101066df9c97c4cf9e93a9cac5b647f96db464459c761",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"file:///<scratch>/objects/canonical/ons-gross-median-weekly-pay'
                "/68cd82408d88d5c54c04660c5dd475b5f6bc35b093d7c4fac77814c429285cf"
                '9/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "68cd82408d88d5c54c04660c5dd475b5f6bc35b093d7c4f'
                'ac77814c429285cf9",\n'
                '      "size_bytes": 719,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/2432506180d4ea36687663ca22f386c92398c038/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/68cd82408d88d5c54c04660c5'
                "dd475b5f6bc35b093d7c4fac77814c429285cf9/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "2432506180d4ea36687663ca22f386c92398c038",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000000d",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-11-30",\n'
                '    "snapshot": "example-broken",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "started_at": "2026-12-07T12:00:27+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
        },
        "failures": {
            "curation": (
                "RefreshError: ONS pay refresh failed in curation; audit: "
                "<scratch>/data/manifests/ons_pay_refresh_00000000000000000000000"
                "00000000c.json"
            ),
            "stale": (
                "RefreshError: ONS pay refresh failed in preflight; audit: "
                "<scratch>/data/manifests/ons_pay_refresh_00000000000000000000000"
                "00000000b.json"
            ),
        },
        "job_status": {
            "fresh": (
                "{\n"
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "status": "success",\n'
                '  "matching_runs": 2,\n'
                '  "latest_run": {\n'
                '    "run_id": "00000000000000000000000000000006",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '000000000000000000000000000006.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:00:11+00:00",\n'
                '    "completed_at": "2026-12-07T12:00:21+00:00",\n'
                '    "duration_seconds": 10.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "latest_success": {\n'
                '    "run_id": "00000000000000000000000000000006",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '000000000000000000000000000006.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:00:11+00:00",\n'
                '    "completed_at": "2026-12-07T12:00:21+00:00",\n'
                '    "duration_seconds": 10.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "last_success_age_hours": 0.9941666666666666,\n'
                '  "max_success_age_hours": 24.0,\n'
                '  "schema_version": 1\n'
                "}"
            ),
            "stale": (
                "{\n"
                '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
                '48e9bde92e8044391",\n'
                '  "pipeline_name": "ons_pay_refresh",\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "status": "stale",\n'
                '  "matching_runs": 2,\n'
                '  "latest_run": {\n'
                '    "run_id": "00000000000000000000000000000006",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '000000000000000000000000000006.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:00:11+00:00",\n'
                '    "completed_at": "2026-12-07T12:00:21+00:00",\n'
                '    "duration_seconds": 10.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "latest_success": {\n'
                '    "run_id": "00000000000000000000000000000006",\n'
                '    "receipt_path": "<scratch>/data/manifests/ons_pay_refresh_00'
                '000000000000000000000000000006.json",\n'
                '    "status": "success",\n'
                '    "started_at": "2026-12-07T12:00:11+00:00",\n'
                '    "completed_at": "2026-12-07T12:00:21+00:00",\n'
                '    "duration_seconds": 10.0,\n'
                '    "completed_sources": 2,\n'
                '    "total_sources": 2,\n'
                '    "failure_phase": null,\n'
                '    "failure_source_index": null\n'
                "  },\n"
                '  "last_success_age_hours": 0.9941666666666666,\n'
                '  "max_success_age_hours": 0.5,\n'
                '  "schema_version": 1\n'
                "}"
            ),
        },
        "layout": [
            ".data.ons-pay-refresh.lock",
            ".objects.ons-pay-refresh.lock",
            "data/",
            "data/gold/",
            "data/gold/ons-gross-median-weekly-pay/",
            "data/gold/ons-gross-median-weekly-pay/v1/",
            "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/",
            (
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                "9e0ae515a84c6d7e57/"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                "9e0ae515a84c6d7e57/geography_year.parquet"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781"
                "eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de9f"
                "9e0ae515a84c6d7e57/local_authority_yoy.parquet"
            ),
            "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/",
            (
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                "0009e107a957df90fc/"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                "0009e107a957df90fc/geography_year.parquet"
            ),
            (
                "data/gold/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b"
                "36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf0"
                "0009e107a957df90fc/local_authority_yoy.parquet"
            ),
            "data/manifests/",
            "data/manifests/ons_pay_curation_00000000000000000000000000000003.json",
            "data/manifests/ons_pay_curation_00000000000000000000000000000005.json",
            "data/manifests/ons_pay_curation_00000000000000000000000000000008.json",
            "data/manifests/ons_pay_curation_0000000000000000000000000000000a.json",
            "data/manifests/ons_pay_refresh_00000000000000000000000000000001.json",
            "data/manifests/ons_pay_refresh_00000000000000000000000000000006.json",
            "data/manifests/registry_handoff_ingestion_00000000000000000000000000000002.json",
            "data/manifests/registry_handoff_ingestion_00000000000000000000000000000004.json",
            "data/manifests/registry_handoff_ingestion_00000000000000000000000000000007.json",
            "data/manifests/registry_handoff_ingestion_00000000000000000000000000000009.json",
            "data/silver/",
            "data/silver/ons-gross-median-weekly-pay/",
            "data/silver/ons-gross-median-weekly-pay/v1/",
            "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c79889781eba96440e8fa6f2ea/",
            (
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                "9f9e0ae515a84c6d7e57/"
            ),
            (
                "data/silver/ons-gross-median-weekly-pay/v1/1f03b672178c89c798897"
                "81eba96440e8fa6f2ea/95be84881235cafff8507517be21a5f37268dac993de"
                "9f9e0ae515a84c6d7e57/observations.parquet"
            ),
            "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/",
            (
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                "f00009e107a957df90fc/"
            ),
            (
                "data/silver/ons-gross-median-weekly-pay/v1/bb0edaa08c9f7569c721c"
                "5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                "f00009e107a957df90fc/observations.parquet"
            ),
            "data/staging/",
            "handoff-broken.json",
            "handoff-first.json",
            "handoff-second.json",
            "jobs/",
            "jobs/refresh.json",
            "objects/",
            "objects/canonical/",
            "objects/canonical/ons-gross-median-weekly-pay/",
            (
                "objects/canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57"
                "d9ad570552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-"
                "weekly-pay.csv"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/95be84881235cafff8"
                "507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/95be84881235cafff8"
                "507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/"
            ),
            (
                "objects/canonical/ons-gross-median-weekly-pay/95be84881235cafff8"
                "507517be21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-"
                "weekly-pay.csv"
            ),
            "registry-broken/",
            "registry-broken/datasets/",
            "registry-broken/datasets/ons-gross-median-weekly-pay/",
            "registry-broken/datasets/ons-gross-median-weekly-pay/raw/",
            "registry-broken/datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",
            "registry-first/",
            "registry-first/datasets/",
            "registry-first/datasets/ons-gross-median-weekly-pay/",
            "registry-first/datasets/ons-gross-median-weekly-pay/raw/",
            "registry-first/datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",
            "registry-second/",
            "registry-second/datasets/",
            "registry-second/datasets/ons-gross-median-weekly-pay/",
            "registry-second/datasets/ons-gross-median-weekly-pay/raw/",
            "registry-second/datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",
        ],
        "monitor": {
            "healthy": {
                "json": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                    '    "source_sha256": '
                    '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                    "  },\n"
                    '  "status": "healthy",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "curation_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Pinned receipts/hashes match"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "table_contract",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Silver/Gold row, schema, and lineage checks passed"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "source_freshness",\n'
                    '      "state": "pass",\n'
                    '      "observed": 7,\n'
                    '      "threshold": 30,\n'
                    '      "detail": "Source retrieval age within SLA"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_rate",\n'
                    '      "state": "pass",\n'
                    '      "observed": 14.285714285714286,\n'
                    '      "threshold": 50.0,\n'
                    '      "detail": "Missing pay share within SLA"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_audit_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 2,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Refresh audit log passed schema/identity checks"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "last_batch",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest refresh batch succeeded"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "vintage_refresh_success",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Selected vintage has a successful refresh audit"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_recency",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.9941666666666666,\n'
                    '      "threshold": 24.0,\n'
                    '      "detail": "Selected vintage refreshed within SLA"\n'
                    "    }\n"
                    "  ],\n"
                    '  "metrics": {\n'
                    '    "curation_integrity": 1,\n'
                    '    "table_integrity": 1,\n'
                    '    "source_age_days": 7,\n'
                    '    "source_rows": 7,\n'
                    '    "rows_without_pay": 1,\n'
                    '    "missing_pay_percent": 14.285714285714286,\n'
                    '    "geography_year_rows": 5,\n'
                    '    "local_authority_yoy_rows": 6,\n'
                    '    "refresh_audit_integrity": 1,\n'
                    '    "last_batch_success": 1,\n'
                    '    "last_vintage_refresh_age_hours": 0.9941666666666666\n'
                    "  },\n"
                    '  "latest_batch_run_id": "00000000000000000000000000000006",\n'
                    '  "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000006"\n'
                    "}"
                ),
                "prometheus": (
                    "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                    "passed (1=yes).\n"
                    "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                    'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                    "the last completed monitoring evaluation.\n"
                    "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                    'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                    'y_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha25'
                    '6="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9'
                    '0fc"} 1796648400\n'
                    "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                    "monitoring checks.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                    'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                    'mit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2c'
                    'f9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 0\n'
                    "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                    "monitoring checks, including unconfigured SLAs.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                    'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                    'mmit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2'
                    'cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 0\n'
                    "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                    "and content hashes verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                    'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                    '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                    '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_table_integrity All three curated table "
                    "schemas, rows and lineage verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_table_integrity gauge\n"
                    'dpl_ons_pay_table_integrity{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                    "retrieval in UTC calendar days.\n"
                    "# TYPE dpl_ons_pay_source_age_days gauge\n"
                    'dpl_ons_pay_source_age_days{model_version="1",registry_commit="b'
                    'b0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb'
                    '825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 7\n'
                    "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                    "# TYPE dpl_ons_pay_source_rows gauge\n"
                    'dpl_ons_pay_source_rows{model_version="1",registry_commit="bb0ed'
                    'aa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4fb825b'
                    'c24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 7\n'
                    "# HELP dpl_ons_pay_rows_without_pay Number of source "
                    "observations lacking numeric pay.\n"
                    "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                    'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                    'bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f4f'
                    'b825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                    "observations without reported pay.\n"
                    "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                    'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                    't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                    'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} '
                    "14.285714285714286\n"
                    "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                    "geography-year summary rows.\n"
                    "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                    'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                    't="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9'
                    'f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 5\n'
                    "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                    "local-authority trend rows.\n"
                    "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                    'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                    'commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256='
                    '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                    'c"} 6\n'
                    "# HELP dpl_ons_pay_refresh_audit_integrity Refresh audit log is "
                    "present and valid (1=yes).\n"
                    "# TYPE dpl_ons_pay_refresh_audit_integrity gauge\n"
                    'dpl_ons_pay_refresh_audit_integrity{model_version="1",registry_c'
                    'ommit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="'
                    '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_last_batch_success Latest ONS pay refresh "
                    "batch succeeded (1=yes).\n"
                    "# TYPE dpl_ons_pay_last_batch_success gauge\n"
                    'dpl_ons_pay_last_batch_success{model_version="1",registry_commit'
                    '="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_sha256="2cf9f'
                    '4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"} 1\n'
                    "# HELP dpl_ons_pay_last_vintage_refresh_age_hours Hours since "
                    "last successful refresh of this pinned vintage.\n"
                    "# TYPE dpl_ons_pay_last_vintage_refresh_age_hours gauge\n"
                    'dpl_ons_pay_last_vintage_refresh_age_hours{model_version="1",reg'
                    'istry_commit="bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",source_s'
                    'ha256="2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a95'
                    '7df90fc"} 0.9941666666666666\n'
                ),
            },
            "refused": "MonitorError: execution age threshold must match the selected workflow",
            "unhealthy": {
                "json": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                    '    "source_sha256": '
                    '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                    "  },\n"
                    '  "status": "unhealthy",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "curation_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Pinned receipts/hashes match"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "table_contract",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Silver/Gold row, schema, and lineage checks passed"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "source_freshness",\n'
                    '      "state": "fail",\n'
                    '      "observed": 48,\n'
                    '      "threshold": 30,\n'
                    '      "detail": "Source retrieval age breached SLA"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_rate",\n'
                    '      "state": "fail",\n'
                    '      "observed": 12.5,\n'
                    '      "threshold": 0.0,\n'
                    '      "detail": "Missing pay share breached SLA"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_audit_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 2,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Refresh audit log passed schema/identity checks"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "last_batch",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest refresh batch succeeded"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "vintage_refresh_success",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Selected vintage has a successful refresh audit"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_recency",\n'
                    '      "state": "fail",\n'
                    '      "observed": 0.9941666666666666,\n'
                    '      "threshold": 0.5,\n'
                    '      "detail": "Selected vintage refresh age breached SLA"\n'
                    "    }\n"
                    "  ],\n"
                    '  "metrics": {\n'
                    '    "curation_integrity": 1,\n'
                    '    "table_integrity": 1,\n'
                    '    "source_age_days": 48,\n'
                    '    "source_rows": 8,\n'
                    '    "rows_without_pay": 1,\n'
                    '    "missing_pay_percent": 12.5,\n'
                    '    "geography_year_rows": 5,\n'
                    '    "local_authority_yoy_rows": 7,\n'
                    '    "refresh_audit_integrity": 1,\n'
                    '    "last_batch_success": 1,\n'
                    '    "last_vintage_refresh_age_hours": 0.9941666666666666\n'
                    "  },\n"
                    '  "latest_batch_run_id": "00000000000000000000000000000006",\n'
                    '  "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000006"\n'
                    "}"
                ),
                "prometheus": (
                    "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                    "passed (1=yes).\n"
                    "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                    'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="1'
                    'f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be8488'
                    '1235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 0\n'
                    "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                    "the last completed monitoring evaluation.\n"
                    "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                    'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                    'y_commit="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha25'
                    '6="95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7'
                    'e57"} 1796648400\n'
                    "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                    "monitoring checks.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                    'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                    'mit="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95'
                    'be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 3\n'
                    "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                    "monitoring checks, including unconfigured SLAs.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                    'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                    'mmit="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="9'
                    '5be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 0\n'
                    "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                    "and content hashes verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                    'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                    '="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be8'
                    '4881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 1\n'
                    "# HELP dpl_ons_pay_table_integrity All three curated table "
                    "schemas, rows and lineage verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_table_integrity gauge\n"
                    'dpl_ons_pay_table_integrity{model_version="1",registry_commit="1'
                    'f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be8488'
                    '1235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 1\n'
                    "# HELP dpl_ons_pay_source_age_days Age of upstream source "
                    "retrieval in UTC calendar days.\n"
                    "# TYPE dpl_ons_pay_source_age_days gauge\n"
                    'dpl_ons_pay_source_age_days{model_version="1",registry_commit="1'
                    'f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be8488'
                    '1235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 48\n'
                    "# HELP dpl_ons_pay_source_rows Number of pinned source observations.\n"
                    "# TYPE dpl_ons_pay_source_rows gauge\n"
                    'dpl_ons_pay_source_rows{model_version="1",registry_commit="1f03b'
                    '672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be84881235'
                    'cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 8\n'
                    "# HELP dpl_ons_pay_rows_without_pay Number of source "
                    "observations lacking numeric pay.\n"
                    "# TYPE dpl_ons_pay_rows_without_pay gauge\n"
                    'dpl_ons_pay_rows_without_pay{model_version="1",registry_commit="'
                    '1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be848'
                    '81235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 1\n'
                    "# HELP dpl_ons_pay_missing_pay_percent Percentage of source "
                    "observations without reported pay.\n"
                    "# TYPE dpl_ons_pay_missing_pay_percent gauge\n"
                    'dpl_ons_pay_missing_pay_percent{model_version="1",registry_commi'
                    't="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be'
                    '84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 12.5\n'
                    "# HELP dpl_ons_pay_geography_year_rows Number of Gold "
                    "geography-year summary rows.\n"
                    "# TYPE dpl_ons_pay_geography_year_rows gauge\n"
                    'dpl_ons_pay_geography_year_rows{model_version="1",registry_commi'
                    't="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be'
                    '84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 5\n'
                    "# HELP dpl_ons_pay_local_authority_yoy_rows Number of Gold "
                    "local-authority trend rows.\n"
                    "# TYPE dpl_ons_pay_local_authority_yoy_rows gauge\n"
                    'dpl_ons_pay_local_authority_yoy_rows{model_version="1",registry_'
                    'commit="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256='
                    '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5'
                    '7"} 7\n'
                    "# HELP dpl_ons_pay_refresh_audit_integrity Refresh audit log is "
                    "present and valid (1=yes).\n"
                    "# TYPE dpl_ons_pay_refresh_audit_integrity gauge\n"
                    'dpl_ons_pay_refresh_audit_integrity{model_version="1",registry_c'
                    'ommit="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="'
                    '95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 1\n'
                    "# HELP dpl_ons_pay_last_batch_success Latest ONS pay refresh "
                    "batch succeeded (1=yes).\n"
                    "# TYPE dpl_ons_pay_last_batch_success gauge\n"
                    'dpl_ons_pay_last_batch_success{model_version="1",registry_commit'
                    '="1f03b672178c89c79889781eba96440e8fa6f2ea",source_sha256="95be8'
                    '4881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"} 1\n'
                    "# HELP dpl_ons_pay_last_vintage_refresh_age_hours Hours since "
                    "last successful refresh of this pinned vintage.\n"
                    "# TYPE dpl_ons_pay_last_vintage_refresh_age_hours gauge\n"
                    'dpl_ons_pay_last_vintage_refresh_age_hours{model_version="1",reg'
                    'istry_commit="1f03b672178c89c79889781eba96440e8fa6f2ea",source_s'
                    'ha256="95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84'
                    'c6d7e57"} 0.9941666666666666\n'
                ),
            },
            "unknown_vintage": {
                "json": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "0000000000000000000000000000000000000000",\n'
                    '    "source_sha256": '
                    '"0000000000000000000000000000000000000000000000000000000000000000"\n'
                    "  },\n"
                    '  "status": "unhealthy",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "curation_integrity",\n'
                    '      "state": "fail",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Pinned vintage not curated"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "table_contract",\n'
                    '      "state": "skipped",\n'
                    '      "observed": null,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No trusted Parquet"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "source_freshness",\n'
                    '      "state": "skipped",\n'
                    '      "observed": null,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No trusted source metadata"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_rate",\n'
                    '      "state": "skipped",\n'
                    '      "observed": null,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No trusted source row counts"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_audit_integrity",\n'
                    '      "state": "pass",\n'
                    '      "observed": 2,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Refresh audit log passed schema/identity checks"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "last_batch",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest refresh batch succeeded"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "vintage_refresh_success",\n'
                    '      "state": "fail",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "No successful refresh audit for requested vintage"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "refresh_recency",\n'
                    '      "state": "skipped",\n'
                    '      "observed": null,\n'
                    '      "threshold": null,\n'
                    '      "detail": "No successful pinned refresh for recency '
                    'evaluation"\n'
                    "    }\n"
                    "  ],\n"
                    '  "metrics": {\n'
                    '    "curation_integrity": 0,\n'
                    '    "table_integrity": null,\n'
                    '    "source_age_days": null,\n'
                    '    "source_rows": null,\n'
                    '    "rows_without_pay": null,\n'
                    '    "missing_pay_percent": null,\n'
                    '    "geography_year_rows": null,\n'
                    '    "local_authority_yoy_rows": null,\n'
                    '    "refresh_audit_integrity": 1,\n'
                    '    "last_batch_success": 1,\n'
                    '    "last_vintage_refresh_age_hours": null\n'
                    "  },\n"
                    '  "latest_batch_run_id": "00000000000000000000000000000006",\n'
                    '  "latest_vintage_success_run_id": null\n'
                    "}"
                ),
                "prometheus": (
                    "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                    "passed (1=yes).\n"
                    "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                    'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="0'
                    '000000000000000000000000000000000000000",source_sha256="00000000'
                    '00000000000000000000000000000000000000000000000000000000"} 0\n'
                    "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                    "the last completed monitoring evaluation.\n"
                    "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                    'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                    'y_commit="0000000000000000000000000000000000000000",source_sha25'
                    '6="0000000000000000000000000000000000000000000000000000000000000'
                    '000"} 1796648400\n'
                    "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                    "monitoring checks.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                    'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                    'mit="0000000000000000000000000000000000000000",source_sha256="00'
                    '00000000000000000000000000000000000000000000000000000000000000"} 2\n'
                    "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                    "monitoring checks, including unconfigured SLAs.\n"
                    "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                    'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                    'mmit="0000000000000000000000000000000000000000",source_sha256="0'
                    '000000000000000000000000000000000000000000000000000000000000000"} 4\n'
                    "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                    "and content hashes verified (1=yes).\n"
                    "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                    'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                    '="0000000000000000000000000000000000000000",source_sha256="00000'
                    '00000000000000000000000000000000000000000000000000000000000"} 0\n'
                    "# HELP dpl_ons_pay_refresh_audit_integrity Refresh audit log is "
                    "present and valid (1=yes).\n"
                    "# TYPE dpl_ons_pay_refresh_audit_integrity gauge\n"
                    'dpl_ons_pay_refresh_audit_integrity{model_version="1",registry_c'
                    'ommit="0000000000000000000000000000000000000000",source_sha256="'
                    '0000000000000000000000000000000000000000000000000000000000000000"} 1\n'
                    "# HELP dpl_ons_pay_last_batch_success Latest ONS pay refresh "
                    "batch succeeded (1=yes).\n"
                    "# TYPE dpl_ons_pay_last_batch_success gauge\n"
                    'dpl_ons_pay_last_batch_success{model_version="1",registry_commit'
                    '="0000000000000000000000000000000000000000",source_sha256="00000'
                    '00000000000000000000000000000000000000000000000000000000000"} 1\n'
                ),
            },
        },
        "never_run": (
            "{\n"
            '  "job_sha256": "9b667e0e0dec4c76bf680f5e73c33c2de367dce6aa597a6'
            '48e9bde92e8044391",\n'
            '  "pipeline_name": "ons_pay_refresh",\n'
            '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
            '  "status": "never_run",\n'
            '  "matching_runs": 0,\n'
            '  "latest_run": null,\n'
            '  "latest_success": null,\n'
            '  "last_success_age_hours": null,\n'
            '  "max_success_age_hours": 24.0,\n'
            '  "schema_version": 1\n'
            "}"
        ),
        "runs": [
            {
                "receipt_path": (
                    "<scratch>/data/manifests/ons_pay_refresh_00000000000000000000000000000001.json"
                ),
                "run_id": "00000000000000000000000000000001",
                "sources": [
                    {
                        "bytes_verified": 725,
                        "curation_receipt_path": (
                            "<scratch>/data/manifests/ons_pay_curation_0000000000000000000000"
                            "0000000003.json"
                        ),
                        "geography_year_rows": 5,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "00000000000000000002.json"
                        ),
                        "local_authority_yoy_rows": 6,
                        "manifest_path": "<scratch>/handoff-first.json",
                        "objects_published": 1,
                        "objects_reused": 0,
                        "parquet_published": 3,
                        "parquet_reused": 0,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "retrieved_at": "2026-11-30",
                        "rows_with_pay": 6,
                        "rows_without_pay": 1,
                        "silver_rows": 7,
                        "source_age_days": 7,
                        "source_rows": 7,
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                    {
                        "bytes_verified": 817,
                        "curation_receipt_path": (
                            "<scratch>/data/manifests/ons_pay_curation_0000000000000000000000"
                            "0000000005.json"
                        ),
                        "geography_year_rows": 5,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "00000000000000000004.json"
                        ),
                        "local_authority_yoy_rows": 7,
                        "manifest_path": "<scratch>/handoff-second.json",
                        "objects_published": 1,
                        "objects_reused": 0,
                        "parquet_published": 3,
                        "parquet_reused": 0,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "retrieved_at": "2026-10-20",
                        "rows_with_pay": 7,
                        "rows_without_pay": 1,
                        "silver_rows": 8,
                        "source_age_days": 48,
                        "source_rows": 8,
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                ],
            },
            {
                "receipt_path": (
                    "<scratch>/data/manifests/ons_pay_refresh_00000000000000000000000000000006.json"
                ),
                "run_id": "00000000000000000000000000000006",
                "sources": [
                    {
                        "bytes_verified": 725,
                        "curation_receipt_path": (
                            "<scratch>/data/manifests/ons_pay_curation_0000000000000000000000"
                            "0000000008.json"
                        ),
                        "geography_year_rows": 5,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "00000000000000000007.json"
                        ),
                        "local_authority_yoy_rows": 6,
                        "manifest_path": "<scratch>/handoff-first.json",
                        "objects_published": 0,
                        "objects_reused": 1,
                        "parquet_published": 0,
                        "parquet_reused": 3,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "retrieved_at": "2026-11-30",
                        "rows_with_pay": 6,
                        "rows_without_pay": 1,
                        "silver_rows": 7,
                        "source_age_days": 7,
                        "source_rows": 7,
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                    {
                        "bytes_verified": 817,
                        "curation_receipt_path": (
                            "<scratch>/data/manifests/ons_pay_curation_0000000000000000000000"
                            "000000000a.json"
                        ),
                        "geography_year_rows": 5,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "00000000000000000009.json"
                        ),
                        "local_authority_yoy_rows": 7,
                        "manifest_path": "<scratch>/handoff-second.json",
                        "objects_published": 0,
                        "objects_reused": 1,
                        "parquet_published": 0,
                        "parquet_reused": 3,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "retrieved_at": "2026-10-20",
                        "rows_with_pay": 7,
                        "rows_without_pay": 1,
                        "silver_rows": 8,
                        "source_age_days": 48,
                        "source_rows": 8,
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                ],
            },
        ],
        "tables": {
            "geography_year.parquet": {
                "columns": [
                    "geography VARCHAR",
                    "pay_year INTEGER",
                    "areas_total BIGINT",
                    "areas_with_pay BIGINT",
                    "areas_without_pay BIGINT",
                    "min_area_weekly_pay_gbp DOUBLE",
                    "median_area_weekly_pay_gbp DOUBLE",
                    "max_area_weekly_pay_gbp DOUBLE",
                    "source_sha256 VARCHAR",
                    "registry_commit VARCHAR",
                ],
                "rows": [
                    (
                        '["Local Authority District", 2022, 2, 2, 0, 100.0, 150.0, '
                        '200.0, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                        '57df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["Local Authority District", 2023, 1, 1, 0, 110.0, 110.0, '
                        '110.0, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                        '57df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["Local Authority District", 2024, 2, 1, 1, 220.0, 220.0, '
                        '220.0, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                        '57df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["Local Authority District", 2025, 1, 1, 0, 130.0, 130.0, '
                        '130.0, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                        '57df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["Region", 2023, 1, 1, 0, 500.0, 500.0, 500.0, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                ],
            },
            "local_authority_yoy.parquet": {
                "columns": [
                    "area_code VARCHAR",
                    "area_name VARCHAR",
                    "reference_date DATE",
                    "pay_year INTEGER",
                    "weekly_pay_gbp DOUBLE",
                    "status_code VARCHAR",
                    "previous_year INTEGER",
                    "previous_weekly_pay_gbp DOUBLE",
                    "yoy_nominal_pct DOUBLE",
                    "source_sha256 VARCHAR",
                    "registry_commit VARCHAR",
                ],
                "rows": [
                    (
                        '["A001", "Area A", "date: 2022-04-01", 2022, 100.0, null, null, '
                        'null, null, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e'
                        '107a957df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["A001", "Area A", "date: 2023-04-01", 2023, 110.0, null, 2022, '
                        "100.0, 10.000000000000009, "
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["A001", "Area A", "date: 2024-04-01", 2024, null, "x", 2023, '
                        '110.0, null, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009'
                        'e107a957df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["A001", "Area A", "date: 2025-04-01", 2025, 130.0, null, 2024, '
                        'null, null, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e'
                        '107a957df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["B001", "Area B", "date: 2022-04-01", 2022, 200.0, null, null, '
                        'null, null, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e'
                        '107a957df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["B001", "Area B", "date: 2024-04-01", 2024, 220.0, null, 2022, '
                        '200.0, null, "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009'
                        'e107a957df90fc", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                ],
            },
            "observations.parquet": {
                "columns": [
                    "area_code VARCHAR",
                    "area_name VARCHAR",
                    "geography VARCHAR",
                    "reference_date DATE",
                    "pay_year INTEGER",
                    "weekly_pay_gbp DOUBLE",
                    "lci_95_gbp DOUBLE",
                    "uci_95_gbp DOUBLE",
                    "status_code VARCHAR",
                    "notes VARCHAR",
                    "source_sha256 VARCHAR",
                    "registry_commit VARCHAR",
                ],
                "rows": [
                    (
                        '["A001", "Area A", "Local Authority District", "date: '
                        '2022-04-01", 2022, 100.0, 90.0, 110.0, null, null, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["A001", "Area A", "Local Authority District", "date: '
                        '2023-04-01", 2023, 110.0, 100.0, 120.0, null, null, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["A001", "Area A", "Local Authority District", "date: '
                        '2024-04-01", 2024, null, null, null, "x", null, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["A001", "Area A", "Local Authority District", "date: '
                        '2025-04-01", 2025, 130.0, 120.0, 140.0, null, null, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["B001", "Area B", "Local Authority District", "date: '
                        '2022-04-01", 2022, 200.0, null, null, null, null, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["B001", "Area B", "Local Authority District", "date: '
                        '2024-04-01", 2024, 220.0, null, null, null, null, '
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                    (
                        '["R001", "Region A", "Region", "date: 2023-04-01", 2023, 500.0, '
                        "null, null, null, null, "
                        '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f'
                        'c", "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b"]'
                    ),
                ],
            },
        },
    },
    "s3": {
        "calls": [
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                "fc/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                "fc/raw/gross-median-weekly-pay.csv"
            ),
            (
                "put example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e"
                "57/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e"
                "57/raw/gross-median-weekly-pay.csv"
            ),
            (
                "put example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                "fc/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                "fc/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e"
                "57/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
            (
                "head example-bucket raw/ons/canonical/ons-gross-median-weekly-pa"
                "y/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e"
                "57/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                "c/raw/gross-median-weekly-pay.csv"
            ),
            (
                "get example-bucket raw/ons/canonical/ons-gross-median-weekly-pay"
                "/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e5"
                "7/raw/gross-median-weekly-pay.csv"
            ),
        ],
        "documents": {
            "ons_pay_load_00000000000000000000000000000018.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:01:10+00:00",\n'
                '  "duration_seconds": 6.0,\n'
                '  "failure": null,\n'
                '  "job_sha256": "e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81'
                '946a43adc4789591e",\n'
                '  "metrics": {\n'
                '    "bytes_verified": 1542,\n'
                '    "max_source_age_days_observed": 48,\n'
                '    "objects_published": 2,\n'
                '    "objects_reused": 0,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "pipeline_name": "ons_pay_load",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2026-12-07",\n'
                '    "max_source_age_days": null\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000018",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "bytes_verified": 725,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000019.json",\n'
                '      "manifest_path": "<scratch>/handoff-first.json",\n'
                '      "objects_published": 1,\n'
                '      "objects_reused": 0,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "bytes_verified": 817,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000001a.json",\n'
                '      "manifest_path": "<scratch>/handoff-second.json",\n'
                '      "objects_published": 1,\n'
                '      "objects_reused": 0,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "started_at": "2026-12-07T12:01:04+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "ons_pay_load_0000000000000000000000000000001b.json": (
                "{\n"
                '  "created_at": "2026-12-07T12:01:17+00:00",\n'
                '  "duration_seconds": 6.0,\n'
                '  "failure": null,\n'
                '  "job_sha256": "e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81'
                '946a43adc4789591e",\n'
                '  "metrics": {\n'
                '    "bytes_verified": 1542,\n'
                '    "max_source_age_days_observed": 48,\n'
                '    "objects_published": 0,\n'
                '    "objects_reused": 2,\n'
                '    "vintages_completed": 2\n'
                "  },\n"
                '  "pipeline_name": "ons_pay_load",\n'
                '  "policy": {\n'
                '    "as_of_utc_date": "2026-12-07",\n'
                '    "max_source_age_days": null\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000001b",\n'
                '  "schema_version": 1,\n'
                '  "sources": [\n'
                "    {\n"
                '      "bytes_verified": 725,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000001c.json",\n'
                '      "manifest_path": "<scratch>/handoff-first.json",\n'
                '      "objects_published": 0,\n'
                '      "objects_reused": 1,\n'
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"\n'
                "    },\n"
                "    {\n"
                '      "bytes_verified": 817,\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000001d.json",\n'
                '      "manifest_path": "<scratch>/handoff-second.json",\n'
                '      "objects_published": 0,\n'
                '      "objects_reused": 1,\n'
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"\n'
                "    }\n"
                "  ],\n"
                '  "started_at": "2026-12-07T12:01:11+00:00",\n'
                '  "status": "success"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_00000000000000000000000000000019.json": (
                "{\n"
                '  "bytes_verified": 725,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:01:07+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "fetch_statistics": {\n'
                '    "attempts": 1,\n'
                '    "cached_bytes": 0,\n'
                '    "cached_objects": 0,\n'
                '    "downloaded_bytes": 725,\n'
                '    "retries": 0\n'
                "  },\n"
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"s3://example-bucket/raw/ons/canonical/ons-gross-median-weekly-p'
                "ay/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9"
                '0fc/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00'
                '009e107a957df90fc",\n'
                '      "size_bytes": 725,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_transport": "https",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "00000000000000000000000000000019",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-11-30",\n'
                '    "snapshot": "example-first",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "source_transport": "https_or_verified_store",\n'
                '  "started_at": "2026-12-07T12:01:06+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_0000000000000000000000000000001a.json": (
                "{\n"
                '  "bytes_verified": 817,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:01:09+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "fetch_statistics": {\n'
                '    "attempts": 1,\n'
                '    "cached_bytes": 0,\n'
                '    "cached_objects": 0,\n'
                '    "downloaded_bytes": 817,\n'
                '    "retries": 0\n'
                "  },\n"
                '  "files_published": 1,\n'
                '  "files_reused": 0,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"s3://example-bucket/raw/ons/canonical/ons-gross-median-weekly-p'
                "ay/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7"
                'e57/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "95be84881235cafff8507517be21a5f37268dac993de9f9'
                'e0ae515a84c6d7e57",\n'
                '      "size_bytes": 817,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_transport": "https",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "published",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000001a",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-10-20",\n'
                '    "snapshot": "example-second",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "source_transport": "https_or_verified_store",\n'
                '  "started_at": "2026-12-07T12:01:08+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_0000000000000000000000000000001c.json": (
                "{\n"
                '  "bytes_verified": 725,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:01:14+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "fetch_statistics": {\n'
                '    "attempts": 0,\n'
                '    "cached_bytes": 725,\n'
                '    "cached_objects": 1,\n'
                '    "downloaded_bytes": 0,\n'
                '    "retries": 0\n'
                "  },\n"
                '  "files_published": 0,\n'
                '  "files_reused": 1,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"s3://example-bucket/raw/ons/canonical/ons-gross-median-weekly-p'
                "ay/2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df9"
                '0fc/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00'
                '009e107a957df90fc",\n'
                '      "size_bytes": 725,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_transport": "verified_store",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "reused",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000001c",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-11-30",\n'
                '    "snapshot": "example-first",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "source_transport": "https_or_verified_store",\n'
                '  "started_at": "2026-12-07T12:01:13+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
            "registry_handoff_ingestion_0000000000000000000000000000001d.json": (
                "{\n"
                '  "bytes_verified": 817,\n'
                '  "citation": "Example publisher, Example weekly pay (2026)",\n'
                '  "created_at": "2026-12-07T12:01:16+00:00",\n'
                '  "dataset_id": "ons-gross-median-weekly-pay",\n'
                '  "duration_seconds": 1.0,\n'
                '  "fetch_statistics": {\n'
                '    "attempts": 0,\n'
                '    "cached_bytes": 817,\n'
                '    "cached_objects": 1,\n'
                '    "downloaded_bytes": 0,\n'
                '    "retries": 0\n'
                "  },\n"
                '  "files_published": 0,\n'
                '  "files_reused": 1,\n'
                '  "license_name": "CC0-1.0",\n'
                '  "license_url": "https://creativecommons.org/publicdomain/zero/'
                '1.0/",\n'
                '  "lifecycle_status": "active",\n'
                '  "manifest_sha256": '
                '"54ff2c1e1fb70761a4e9b778019bda45885d954309e1902621a724a126f73641",\n'
                '  "manifest_version": 1,\n'
                '  "objects": [\n'
                "    {\n"
                '      "destination_uri": '
                '"s3://example-bucket/raw/ons/canonical/ons-gross-median-weekly-p'
                "ay/95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7"
                'e57/raw/gross-median-weekly-pay.csv",\n'
                '      "format": "csv",\n'
                '      "role": "raw",\n'
                '      "sha256": "95be84881235cafff8507517be21a5f37268dac993de9f9'
                'e0ae515a84c6d7e57",\n'
                '      "size_bytes": 817,\n'
                '      "source_path": '
                '"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pa'
                'y.csv",\n'
                '      "source_transport": "verified_store",\n'
                '      "source_uri": "https://raw.githubusercontent.com/DiogoRibe'
                "iro7/data/1f03b672178c89c79889781eba96440e8fa6f2ea/datasets/ons-"
                'gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",\n'
                '      "status": "reused",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv"\n'
                "    }\n"
                "  ],\n"
                '  "pipeline_name": "registry_handoff_ingestion",\n'
                '  "plan_locally_verified": true,\n'
                '  "registry": {\n'
                '    "commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '    "repository": "DiogoRibeiro7/data"\n'
                "  },\n"
                '  "run_id": "0000000000000000000000000000001d",\n'
                '  "source": {\n'
                '    "publisher": "Example publisher",\n'
                '    "retrieved_at": "2026-10-20",\n'
                '    "snapshot": "example-second",\n'
                '    "url": "https://example.org/weekly-pay"\n'
                "  },\n"
                '  "source_transport": "https_or_verified_store",\n'
                '  "started_at": "2026-12-07T12:01:15+00:00",\n'
                '  "status": "success",\n'
                '  "title": "Example gross median weekly pay"\n'
                "}\n"
            ),
        },
        "requests": [
            [
                (
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/bb0edaa08c9"
                    "f7569c721c5b36cfd79fa8520ef4b/datasets/ons-gross-median-weekly-p"
                    "ay/raw/gross-median-weekly-pay.csv"
                ),
                "GET",
                [
                    [
                        "Accept-encoding",
                        "identity",
                    ],
                    [
                        "User-agent",
                        "data-platform-lab/registry-fetch",
                    ],
                ],
                12.5,
            ],
            [
                (
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1f03b672178"
                    "c89c79889781eba96440e8fa6f2ea/datasets/ons-gross-median-weekly-p"
                    "ay/raw/gross-median-weekly-pay.csv"
                ),
                "GET",
                [
                    [
                        "Accept-encoding",
                        "identity",
                    ],
                    [
                        "User-agent",
                        "data-platform-lab/registry-fetch",
                    ],
                ],
                12.5,
            ],
        ],
        "runs": [
            {
                "receipt_path": (
                    "<scratch>/data/manifests/ons_pay_load_00000000000000000000000000000018.json"
                ),
                "run_id": "00000000000000000000000000000018",
                "sources": [
                    {
                        "bytes_verified": 725,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "00000000000000000019.json"
                        ),
                        "manifest_path": "<scratch>/handoff-first.json",
                        "objects_published": 1,
                        "objects_reused": 0,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "retrieved_at": "2026-11-30",
                        "source_age_days": 7,
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                    {
                        "bytes_verified": 817,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "0000000000000000001a.json"
                        ),
                        "manifest_path": "<scratch>/handoff-second.json",
                        "objects_published": 1,
                        "objects_reused": 0,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "retrieved_at": "2026-10-20",
                        "source_age_days": 48,
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                ],
            },
            {
                "receipt_path": (
                    "<scratch>/data/manifests/ons_pay_load_0000000000000000000000000000001b.json"
                ),
                "run_id": "0000000000000000000000000000001b",
                "sources": [
                    {
                        "bytes_verified": 725,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "0000000000000000001c.json"
                        ),
                        "manifest_path": "<scratch>/handoff-first.json",
                        "objects_published": 0,
                        "objects_reused": 1,
                        "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                        "retrieved_at": "2026-11-30",
                        "source_age_days": 7,
                        "source_sha256": (
                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                        ),
                    },
                    {
                        "bytes_verified": 817,
                        "ingestion_receipt_path": (
                            "<scratch>/data/manifests/registry_handoff_ingestion_000000000000"
                            "0000000000000000001d.json"
                        ),
                        "manifest_path": "<scratch>/handoff-second.json",
                        "objects_published": 0,
                        "objects_reused": 1,
                        "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",
                        "retrieved_at": "2026-10-20",
                        "source_age_days": 48,
                        "source_sha256": (
                            "95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57"
                        ),
                    },
                ],
            },
        ],
        "verification": [
            (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "healthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '0000018.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_00000000000000000000000000000018.json>",\n'
                '  "load_run_id": "00000000000000000000000000000018",\n'
                '  "load_job_sha256": '
                '"e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81946a43adc4789591e",\n'
                '  "max_source_age_days": null,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 2,\n'
                '  "bytes_verified": 1542,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000019.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000019.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 725,\n'
                '      "bytes_read": 725,\n'
                '      "observed_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "integrity": "verified"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000001a.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000001a.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ],\n"
                '  "object_store": {\n'
                '    "backend": "s3",\n'
                '    "bucket": "example-bucket",\n'
                '    "key_prefix": "raw/ons",\n'
                '    "endpoint_url": "http://127.0.0.1:3900",\n'
                '    "region": "example-region"\n'
                "  }\n"
                "}"
            ),
            (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "unhealthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '0000018.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_00000000000000000000000000000018.json>",\n'
                '  "load_run_id": "00000000000000000000000000000018",\n'
                '  "load_job_sha256": '
                '"e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81946a43adc4789591e",\n'
                '  "max_source_age_days": null,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 1,\n'
                '  "bytes_verified": 817,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000019.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000019.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": 725,\n'
                '      "bytes_read": 725,\n'
                '      "observed_sha256": '
                '"67ec18ddaa353ed2cd8548431fa9fcea787e6821d5d9e9436df306399ac0ed89",\n'
                '      "integrity": "checksum_mismatch"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000001a.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000001a.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ],\n"
                '  "object_store": {\n'
                '    "backend": "s3",\n'
                '    "bucket": "example-bucket",\n'
                '    "key_prefix": "raw/ons",\n'
                '    "endpoint_url": "http://127.0.0.1:3900",\n'
                '    "region": "example-region"\n'
                "  }\n"
                "}"
            ),
            (
                "{\n"
                '  "schema_version": 1,\n'
                '  "status": "unhealthy",\n'
                '  "writes": false,\n'
                '  "checked_at_utc": "2026-12-07T13:00:00+00:00",\n'
                '  "load_audit_path": '
                '"<scratch>/data/manifests/ons_pay_load_0000000000000000000000000'
                '0000018.json",\n'
                '  "load_audit_sha256": "<sha256 of '
                'data/manifests/ons_pay_load_00000000000000000000000000000018.json>",\n'
                '  "load_run_id": "00000000000000000000000000000018",\n'
                '  "load_job_sha256": '
                '"e26cdd6842364d459bc069ba61a28b4fa08565cbfd9ff81946a43adc4789591e",\n'
                '  "max_source_age_days": null,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864,\n'
                '  "objects_expected": 2,\n'
                '  "objects_verified": 1,\n'
                '  "bytes_verified": 817,\n'
                '  "sources": [\n'
                "    {\n"
                '      "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",\n'
                '      "source_sha256": '
                '"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/2cf9f4fb825bc24a57d9ad570'
                "552095c2e9dccd1b29bf00009e107a957df90fc/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '000000000000000000019.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '0000000019.json>",\n'
                '      "retrieved_at": "2026-11-30",\n'
                '      "source_age_days": 7,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 725,\n'
                '      "stored_size_bytes": null,\n'
                '      "bytes_read": 0,\n'
                '      "observed_sha256": null,\n'
                '      "integrity": "missing"\n'
                "    },\n"
                "    {\n"
                '      "registry_commit": "1f03b672178c89c79889781eba96440e8fa6f2ea",\n'
                '      "source_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "storage_key": '
                '"canonical/ons-gross-median-weekly-pay/95be84881235cafff8507517b'
                "e21a5f37268dac993de9f9e0ae515a84c6d7e57/raw/gross-median-weekly-"
                'pay.csv",\n'
                '      "ingestion_receipt_path": '
                '"<scratch>/data/manifests/registry_handoff_ingestion_00000000000'
                '00000000000000000001a.json",\n'
                '      "ingestion_receipt_sha256": "<sha256 of '
                "data/manifests/registry_handoff_ingestion_0000000000000000000000"
                '000000001a.json>",\n'
                '      "retrieved_at": "2026-10-20",\n'
                '      "source_age_days": 48,\n'
                '      "freshness_passed": null,\n'
                '      "expected_size_bytes": 817,\n'
                '      "stored_size_bytes": 817,\n'
                '      "bytes_read": 817,\n'
                '      "observed_sha256": '
                '"95be84881235cafff8507517be21a5f37268dac993de9f9e0ae515a84c6d7e57",\n'
                '      "integrity": "verified"\n'
                "    }\n"
                "  ],\n"
                '  "object_store": {\n'
                '    "backend": "s3",\n'
                '    "bucket": "example-bucket",\n'
                '    "key_prefix": "raw/ons",\n'
                '    "endpoint_url": "http://127.0.0.1:3900",\n'
                '    "region": "example-region"\n'
                "  }\n"
                "}"
            ),
        ],
    },
    "sql": {
        "catalog_sha256": "62bf4dac314280c65bfec2a49872d67974db10af14c8a4b84c70166fb11252b9",
        "catalog_sha256_missing": "CatalogError: curated output cannot be read",
        "curation_sha256_file": "62bf4dac314280c65bfec2a49872d67974db10af14c8a4b84c70166fb11252b9",
        "hash_stream": {
            "checksum_mismatch": {
                "bytes_read": 2304000,
                "integrity": "checksum_mismatch",
                "observed_sha": "5a2454335b053b57730390906a5f181c32f5b4136d3954d7b15c7bafe35d19af",
                "outcome": "ok",
                "stored_size": 2304000,
            },
            "empty": {
                "bytes_read": 0,
                "integrity": "verified",
                "observed_sha": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "outcome": "ok",
                "stored_size": 0,
            },
            "longer_body": {
                "bytes_read": 2304001,
                "integrity": "size_mismatch",
                "observed_sha": None,
                "outcome": "ok",
                "stored_size": 2304000,
            },
            "oversized_read": {
                "bytes_read": 0,
                "integrity": "unreadable",
                "observed_sha": None,
                "outcome": "ValueError: Invalid bounded stream response.",
                "stored_size": 2304000,
            },
            "shorter_body": {
                "bytes_read": 2303999,
                "integrity": "size_mismatch",
                "observed_sha": None,
                "outcome": "ok",
                "stored_size": 2304000,
            },
            "stored_size_differs": {
                "bytes_read": 0,
                "integrity": "size_mismatch",
                "observed_sha": None,
                "outcome": "ok",
                "stored_size": 2303999,
            },
            "verified": {
                "bytes_read": 2304000,
                "integrity": "verified",
                "observed_sha": "62bf4dac314280c65bfec2a49872d67974db10af14c8a4b84c70166fb11252b9",
                "outcome": "ok",
                "stored_size": 2304000,
            },
        },
        "sql": {
            "ons_pay_geography_year.sql": (
                "1744d4eab3030e56108194323a81c990dee599333066906331342d0b4712c7c2"
            ),
            "ons_pay_local_authority_yoy.sql": (
                "fa17d6b2b159abbed93b0bb51b5a5e51c3fd634e4f3a7fcc13b5336ec0605aac"
            ),
            "ons_pay_quality.sql": (
                "d435e30079035455fd9d6262acf2026bda76490c437384f662623a3f804b8a0e"
            ),
            "ons_pay_silver.sql": (
                "fe8cbd46327293d24744110d61d746e6b73dd527b2f6ff8ef20f44a53c3abe28"
            ),
        },
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    modules = SimpleNamespace(
        curation=curation,
        curation_cli=curation_cli,
        catalog=catalog,
        refresh=refresh,
        refresh_job=refresh_job,
        job_preparation=job_preparation,
        refresh_cli=refresh_cli,
        transform=transform,
        transform_cli=transform_cli,
        batch_audit=batch_audit,
        transform_audits=transform_audits,
        monitor=monitor,
        monitor_cli=monitor_cli,
        job_status=job_status,
        job_status_cli=job_status_cli,
        load_verification=load_verification,
        load_verification_cli=load_verification_cli,
        handoff=registry_handoff,
        fetch=registry_fetch,
        LocalBlobStore=LocalBlobStore,
        S3BlobStore=S3BlobStore,
        S3Storage=S3Storage,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
