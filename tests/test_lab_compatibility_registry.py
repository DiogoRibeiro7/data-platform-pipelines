"""Byte-equality with data-platform-lab for the P6-1 modules: registry handoffs, the run guard,
the PostgreSQL dataset service and the registry ingestion inputs.

The receipts that registry handoff ingestion writes (``registry/handoff.py``), the migration
ledger that the dataset service records and checks (the SHA-256 of each migration and the
packaged SQL it is computed from, ``serving/postgres_service.py``), every statement the service
sends, the guard files of the local run guard and the inventory and cache that
``scripts/registry_ingest_inputs.py`` prepares must not change when the lab starts importing
these modules from here: stored receipts are compared with new ones, and PostgreSQL databases
already hold the ledger. Every expected value below was computed by running the lab's own code at
``SOURCE_COMMIT`` (a ``git archive`` export, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow
26.0.1, on Python 3.13), and frozen here. The ``inputs`` group is the exception: since 0.4.1 it is
frozen from the lab's ``scripts/registry_ingest_inputs.py`` at ``INPUTS_COMMIT``, which has the
catalogue guard, so its stand-in registry lists its datasets as a real registry does. The scenario
code is shared: it is the code that ran against the lab. Clocks and run identifiers are fixed, HTTP
and PostgreSQL are recording stand-ins, Git checkouts are built with fixed commits, and every input
is a neutral example.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterator
from dataclasses import asdict
from datetime import UTC, datetime
from email.message import Message
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from urllib.error import HTTPError

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore

from data_platform_pipelines.orchestration import run_guard
from data_platform_pipelines.registry import cli as registry_cli
from data_platform_pipelines.registry import fetch as registry_fetch
from data_platform_pipelines.registry import handoff as registry_handoff
from data_platform_pipelines.serving import postgres_service, postgres_service_cli

SOURCE_COMMIT = "3c77d3129c0fd0676b63c0ffa518bc9b7d261211"
# The lab commit the inputs group is frozen from (0.4.1): b06d14e added check_catalog to
# scripts/registry_ingest_inputs.py, and the file is the same blob here and at this commit.
INPUTS_COMMIT = "d3ca18a046bf14596ca9c1464647555a124f8d44"
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "registry_ingest_inputs.py"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# ingestion/registry_handoff.py, ingestion/registry_fetch.py, ingestion/registry_cli.py,
# orchestration/local_run_guard.py, serving/postgres_service.py, serving/postgres_service_cli.py
# and scripts/registry_ingest_inputs.py at SOURCE_COMMIT. ``scenarios`` takes ``modules``, the
# modules it drives in the roles the lab's play (``handoff``, ``fetch``, ``cli``, ``guard``,
# ``service``, ``service_cli`` and ``inputs``, the loaded script, with the ``LocalBlobStore`` and
# ``S3BlobStore`` classes), and an empty scratch directory.

COMMIT_TIME = 1767225600
"""2026-01-01T00:00:00Z: the author and committer time of every fixture commit."""
REPOSITORY = "example-owner/example-registry"
DATASET_ID = "example-events"
RAW = f"datasets/{DATASET_ID}/raw/events.csv"
DERIVED = f"datasets/{DATASET_ID}/derived/summary.csv"
RAW_BYTES = b"event_id,value\n1,10\n2,20\n"
DERIVED_BYTES = b"total\n30\n"
RUN_ID = "0123456789abcdef0123456789abcdef"
STARTED = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
FINISHED = datetime(2026, 12, 7, 12, 0, 1, 500000, tzinfo=UTC)
ENVIRONMENT = ("DPL_S3_BUCKET", "DPL_S3_ENDPOINT_URL", "AWS_DEFAULT_REGION", "DPL_S3_KEY_PREFIX")
"""Variables the registry command reads for its defaults; unset while the scenarios run."""


def _digest(data: str | bytes) -> str:
    return hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data).hexdigest()


def _plain(value: Any) -> Any:
    """``value`` with tuples as lists and paths as POSIX strings, as JSON would hold it."""
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    if isinstance(value, Path):
        return value.as_posix()
    return value


def _outcome(function: Callable[[], Any]) -> str:
    """``ok``, or the class and message of what ``function()`` raised."""
    try:
        function()
    except SystemExit as stop:
        return f"SystemExit: {stop.code}"
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return "ok"


def _returned(function: Callable[[], Any]) -> str:
    """The ``repr`` of what ``function()`` returned, or the class and message of what it raised."""
    try:
        return repr(function())
    except Exception as error:
        return f"{type(error).__name__}: {error}"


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
def _environment() -> Iterator[None]:
    saved = {name: os.environ.pop(name) for name in ENVIRONMENT if name in os.environ}
    try:
        yield
    finally:
        os.environ.update(saved)


def _captured(function: Callable[[], Any]) -> dict[str, Any]:
    """What ``function()`` printed on stdout and stderr, and its exit status."""
    out, err = io.StringIO(), io.StringIO()
    status: Any = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            function()
        except SystemExit as stop:
            status = stop.code
    return {"status": status, "stdout": out.getvalue(), "stderr": err.getvalue()}


class _Clock:
    """Stands in for ``datetime`` in the handoff module: every run starts and finishes on time."""

    def __init__(self) -> None:
        self.calls = 0

    def now(self, tz: Any = None) -> datetime:
        self.calls += 1
        return FINISHED if self.calls % 2 == 0 else STARTED


def _run_id() -> uuid.UUID:
    return uuid.UUID(RUN_ID)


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


def _object(commit: str, path: str, payload: bytes, *, sized: bool = True) -> dict[str, Any]:
    sha = _digest(payload)
    relative = path.removeprefix(f"datasets/{DATASET_ID}/")
    return {
        "source_path": path,
        "source_uri": f"https://raw.githubusercontent.com/{REPOSITORY}/{commit}/{path}",
        "sha256": sha,
        "role": relative.split("/")[0],
        "format": "csv",
        "storage_key": f"canonical/{DATASET_ID}/{sha}/{relative}",
        "size_bytes": len(payload) if sized else None,
    }


def _manifest(commit: str, objects: list[dict[str, Any]], verified: bool = True) -> dict[str, Any]:
    return {
        "manifest_version": 1,
        "dataset_id": DATASET_ID,
        "title": "Example events",
        "lifecycle_status": "active",
        "registry": {"repository": REPOSITORY, "commit": commit},
        "source": {
            "publisher": "Example publisher",
            "url": "https://example.org/events",
            "snapshot": "2026-11",
            "retrieved_at": "2026-11-30",
        },
        "license": {
            "name": "CC0-1.0",
            "url": "https://creativecommons.org/publicdomain/zero/1.0/",
            "redistribution": "allowed",
        },
        "citation": "Example publisher, Example events (2026)",
        "local_bytes_verified": verified,
        "objects": objects,
    }


def _write(path: Path, document: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(json.dumps(document, indent=2).encode("utf-8"))
    return path


def _receipt(path: Path, *roots: Path) -> str:
    """A receipt's text with LF line ends (it is written in text mode) and neutral roots."""
    text = path.read_bytes().replace(b"\r\n", b"\n").decode("utf-8")
    for number, root in enumerate(roots):
        text = text.replace(root.as_uri(), f"file:///root{number}")
    return text


def _result(result: Any) -> dict[str, Any]:
    return {
        "run_id": result.run_id,
        "dataset_id": result.dataset_id,
        "files_published": result.files_published,
        "files_reused": result.files_reused,
        "bytes_verified": result.bytes_verified,
        "receipt": result.receipt_path.name,
    }


class _MissingObject(Exception):
    def __init__(self) -> None:
        super().__init__("NoSuchKey")
        self.response = {"Error": {"Code": "NoSuchKey"}}


class _MemoryS3:
    """An S3 client stand-in that keeps objects in memory."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        if kwargs["Key"] not in self.objects:
            raise _MissingObject
        return {"ContentLength": len(self.objects[kwargs["Key"]])}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects[f"{kwargs['Bucket']}:{kwargs['Key']}"] = kwargs["Body"]
        self.objects[kwargs["Key"]] = kwargs["Body"]
        return {}

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        if kwargs["Key"] not in self.objects:
            raise _MissingObject
        return {"Body": io.BytesIO(self.objects[kwargs["Key"]])}

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        return {}


class _DictStore:
    """A BlobStore of neither built-in kind, which the receipt addresses as ``blob:///``."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def exists(self, key: str) -> bool:
        return key in self.objects

    def get_bytes(self, key: str) -> bytes:
        return self.objects[key]

    def put_bytes(self, key: str, payload: bytes) -> None:
        self.objects[key] = payload


def handoff_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Plans, receipts and refusals of ``parse_handoff`` and ``ingest_handoff``."""
    handoff = modules.handoff
    registry = scratch / "registry"
    commit = _checkout(registry, {RAW: RAW_BYTES, DERIVED: DERIVED_BYTES}, "Example registry")
    objects = [_object(commit, RAW, RAW_BYTES), _object(commit, DERIVED, DERIVED_BYTES)]
    manifest = _manifest(commit, objects)
    path = _write(scratch / "handoff.json", manifest)
    results: dict[str, Any] = {
        "commit": commit,
        "manifest_sha256": _digest(path.read_bytes()),
        "plan": _plain(asdict(handoff.parse_handoff(manifest))),
    }
    receipts = scratch / "receipts"
    with _patched(handoff, datetime=_Clock(), uuid4=_run_id):
        store = modules.LocalBlobStore(scratch / "objects")
        first = handoff.ingest_handoff(
            manifest_path=path,
            registry_root=registry,
            store=store,
            receipt_dir=receipts,
            expected_manifest_sha256=results["manifest_sha256"],
        )
        results["local_first"] = _result(first)
        results["local_first_receipt"] = _receipt(first.receipt_path, store.root)
        second = handoff.ingest_handoff(
            manifest_path=path, registry_root=registry, store=store, receipt_dir=receipts
        )
        results["local_rerun"] = _result(second)
        results["local_rerun_receipt_sha256"] = _digest(_receipt(second.receipt_path, store.root))
        results["receipt_files"] = sorted(item.name for item in receipts.iterdir())
        results["stored"] = sorted(
            [path.relative_to(store.root).as_posix(), _digest(path.read_bytes())]
            for path in store.root.rglob("*")
            if path.is_file()
        )
        client = _MemoryS3()
        s3 = modules.S3BlobStore(client, bucket="example-bucket", key_prefix="example-prefix")
        on_s3 = handoff.ingest_handoff(
            manifest_path=path,
            registry_root=registry,
            store=s3,
            receipt_dir=scratch / "s3-receipts",
        )
        results["s3"] = _result(on_s3)
        results["s3_receipt_sha256"] = _digest(_receipt(on_s3.receipt_path))
        results["s3_keys"] = sorted(key for key in client.objects if ":" not in key)
        other = _DictStore()
        elsewhere = handoff.ingest_handoff(
            manifest_path=path,
            registry_root=registry,
            store=other,
            receipt_dir=scratch / "other-receipts",
        )
        results["other_receipt_sha256"] = _digest(_receipt(elsewhere.receipt_path))
        unsized = _manifest(commit, [_object(commit, RAW, RAW_BYTES, sized=False)], False)
        unverified = handoff.ingest_handoff(
            manifest_path=_write(scratch / "unsized.json", unsized),
            registry_root=registry,
            store=_DictStore(),
            receipt_dir=scratch / "unsized-receipts",
        )
        results["unsized_receipt_sha256"] = _digest(_receipt(unverified.receipt_path))

        def ingest(manifest_path: Path, store: Any, receipt_dir: Path, **extra: Any) -> None:
            handoff.ingest_handoff(
                manifest_path=manifest_path,
                registry_root=registry,
                store=store,
                receipt_dir=receipt_dir,
                **extra,
            )

        corrupt = _DictStore()
        corrupt.objects[objects[0]["storage_key"]] = b"corruption"
        (scratch / "not-utf8.json").write_bytes(b"\xff\xfe")
        results["ingest_refusals"] = [
            _outcome(
                lambda: ingest(
                    path, _DictStore(), scratch / "r1", expected_manifest_sha256="0" * 64
                )
            ),
            _outcome(
                lambda: ingest(path, _DictStore(), scratch / "r2", expected_manifest_sha256="short")
            ),
            _outcome(lambda: ingest(path, _DictStore(), registry / "receipts")),
            _outcome(
                lambda: ingest(path, modules.LocalBlobStore(registry / "objects"), scratch / "r3")
            ),
            _outcome(lambda: ingest(path, corrupt, scratch / "r4")),
            _outcome(lambda: ingest(scratch / "not-utf8.json", _DictStore(), scratch / "r5")),
        ]
        wrong = _manifest("0" * 40, [_object("0" * 40, RAW, RAW_BYTES)])
        results["ingest_refusals"].append(
            _outcome(
                lambda: ingest(_write(scratch / "wrong.json", wrong), _DictStore(), scratch / "r6")
            )
        )
        (registry / RAW).write_bytes(b"tampered")
        results["ingest_refusals"].append(
            _outcome(lambda: ingest(path, _DictStore(), scratch / "r7"))
        )
        forged = _manifest(commit, [_object(commit, RAW, b"tampered")])
        results["ingest_refusals"].append(
            _outcome(
                lambda: ingest(
                    _write(scratch / "forged.json", forged), _DictStore(), scratch / "r8"
                )
            )
        )
        (registry / RAW).write_bytes(RAW_BYTES)
        results["refused_receipts"] = [
            name for name in (f"r{number}" for number in range(1, 9)) if (scratch / name).exists()
        ]
    results["parse_refusals"] = _parse_refusals(handoff, commit)
    return results


def _parse_refusals(handoff: Any, commit: str) -> list[str]:
    """What ``parse_handoff`` says about each invalid manifest."""
    good = _manifest(
        commit, [_object(commit, RAW, RAW_BYTES), _object(commit, DERIVED, DERIVED_BYTES)]
    )

    def changed(**changes: Any) -> dict[str, Any]:
        document: dict[str, Any] = json.loads(json.dumps(good))
        document.update(changes)
        return document

    def with_object(**changes: Any) -> dict[str, Any]:
        document: dict[str, Any] = json.loads(json.dumps(good))
        document["objects"][0].update(changes)
        return document

    duplicate = json.loads(json.dumps(good))
    duplicate["objects"].append(dict(duplicate["objects"][0]))
    missing = json.loads(json.dumps(good))
    del missing["citation"], missing["title"]
    cases: list[Any] = [
        [],
        missing,
        changed(manifest_version=2),
        changed(manifest_version=True),
        changed(dataset_id="../escape"),
        changed(dataset_id=" "),
        changed(lifecycle_status="draft"),
        changed(local_bytes_verified="yes"),
        changed(registry={"repository": "not a repository", "commit": commit}),
        changed(registry={"repository": REPOSITORY, "commit": commit.upper()}),
        changed(registry={"repository": REPOSITORY}),
        changed(
            license={"name": "Restricted", "url": "https://example.org", "redistribution": "no"}
        ),
        changed(source={"publisher": "", "url": "u", "snapshot": "s", "retrieved_at": "r"}),
        changed(objects=[]),
        changed(objects={}),
        with_object(sha256="invalid"),
        with_object(role="other"),
        with_object(source_path=f"datasets/{DATASET_ID}/raw/../secret.csv"),
        with_object(source_path=f"datasets/{DATASET_ID}/raw\\events.csv"),
        with_object(source_path="datasets/other/raw/events.csv"),
        with_object(storage_key=f"canonical/{DATASET_ID}/incorrect/raw/events.csv"),
        with_object(source_uri="https://example.org/anything"),
        with_object(size_bytes=-1),
        with_object(size_bytes=True),
        with_object(size_bytes=None),
        with_object(format=""),
        duplicate,
    ]
    return [_outcome(partial(handoff.parse_handoff, case)) for case in cases]


class _Response(io.BytesIO):
    """An HTTP response stand-in for one object."""

    def __init__(
        self, url: str, payload: bytes, status: int = 200, headers: dict[str, str] | None = None
    ) -> None:
        super().__init__(payload)
        self.url = url
        self.status = status
        self.headers = headers or {}

    def geturl(self) -> str:
        return self.url


class _Opener:
    """Serves queued answers per URL and records every request."""

    def __init__(self, answers: dict[str, list[Any]]) -> None:
        self.answers = answers
        self.requests: list[Any] = []

    def open(self, request: Any, timeout: float) -> Any:
        self.requests.append(
            [request.full_url, request.get_method(), sorted(request.header_items()), timeout]
        )
        answer = self.answers[request.full_url].pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer


def _unavailable(url: str, retry_after: str) -> HTTPError:
    headers = Message()
    headers["Retry-After"] = retry_after
    return HTTPError(url, 503, "Service Unavailable", headers, io.BytesIO(b""))


def fetch_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Plans, receipts, requests, retries and refusals of the pinned HTTPS fetch."""
    fetch = modules.fetch
    commit = "a" * 40
    objects = [
        _object(commit, RAW, RAW_BYTES),
        _object(commit, DERIVED, DERIVED_BYTES, sized=False),
    ]
    path = _write(scratch / "handoff.json", _manifest(commit, objects, verified=False))
    options = fetch.RegistryFetchOptions(REPOSITORY, commit, DATASET_ID)
    results: dict[str, Any] = {
        "plan": _plain(asdict(fetch.plan_registry_fetch(manifest_path=path, options=options)))
    }
    raw_url, derived_url = objects[0]["source_uri"], objects[1]["source_uri"]
    sleeps: list[float] = []

    def run(name: str, answers: dict[str, list[Any]], store: Any, **changes: Any) -> None:
        opener = _Opener(answers)
        chosen = fetch.RegistryFetchOptions(REPOSITORY, commit, DATASET_ID, **changes)
        with _patched(fetch, build_opener=lambda *handlers: opener, sleep=sleeps.append):
            result = fetch.ingest_registry_fetch(
                manifest_path=path,
                options=chosen,
                store=store,
                receipt_dir=scratch / f"{name}-receipts",
            )
        results[name] = _result(result)
        results[f"{name}_receipt"] = _receipt(result.receipt_path)
        results[f"{name}_requests"] = opener.requests

    with _patched(modules.handoff, datetime=_Clock(), uuid4=_run_id):
        run(
            "https",
            {
                raw_url: [
                    _Response(raw_url, RAW_BYTES, headers={"Content-Length": str(len(RAW_BYTES))})
                ],
                derived_url: [_Response(derived_url, DERIVED_BYTES)],
            },
            _DictStore(),
        )
        run(
            "retried",
            {
                raw_url: [_unavailable(raw_url, "2"), _Response(raw_url, RAW_BYTES)],
                derived_url: [ConnectionResetError("reset"), _Response(derived_url, DERIVED_BYTES)],
            },
            _DictStore(),
            max_attempts=3,
            retry_delay_seconds=0.5,
        )
        cached = _DictStore()
        cached.objects[objects[0]["storage_key"]] = RAW_BYTES
        run(
            "reused",
            {derived_url: [_Response(derived_url, DERIVED_BYTES)]},
            cached,
            reuse_verified=True,
        )
    results["sleeps"] = sleeps

    def refused(answers: dict[str, list[Any]], **changes: Any) -> str:
        opener = _Opener(answers)

        def attempt() -> None:
            chosen = fetch.RegistryFetchOptions(REPOSITORY, commit, DATASET_ID, **changes)
            with _patched(fetch, build_opener=lambda *handlers: opener, sleep=lambda delay: None):
                fetch.ingest_registry_fetch(
                    manifest_path=path,
                    options=chosen,
                    store=_DictStore(),
                    receipt_dir=scratch / "refused-receipts",
                )

        return _outcome(attempt)

    results["fetch_refusals"] = [
        refused({raw_url: [_Response(raw_url, RAW_BYTES, headers={"Content-Encoding": "gzip"})]}),
        refused({raw_url: [_Response("https://example.org/moved", RAW_BYTES)]}),
        refused({raw_url: [_Response(raw_url, RAW_BYTES, status=203)]}),
        refused({raw_url: [_Response(raw_url, RAW_BYTES, headers={"Content-Length": "x"})]}),
        refused({raw_url: [_Response(raw_url, RAW_BYTES, headers={"Content-Length": "5"})]}),
        refused({raw_url: [_Response(raw_url, b"tampered,bytes\n1,10\n2,2\n")]}),
        refused(
            {raw_url: [_unavailable(raw_url, "31"), _Response(raw_url, RAW_BYTES)]}, max_attempts=2
        ),
        refused({raw_url: [_unavailable(raw_url, "1")]}),
        refused({raw_url: [ConnectionResetError("reset")]}),
        refused({raw_url: [PermissionError("denied")]}, max_attempts=3),
        refused({}, max_object_bytes=8),
        refused(
            {raw_url: [_Response(raw_url, RAW_BYTES)], derived_url: []},
            max_total_bytes=len(RAW_BYTES),
        ),
        _outcome(
            lambda: fetch.ingest_registry_fetch(
                manifest_path=path,
                options=options,
                store=_DictStore(),
                receipt_dir=scratch / "refused-receipts",
                expected_manifest_sha256="0" * 64,
            )
        ),
    ]
    bad_options: list[dict[str, Any]] = [
        {"repository": "owner/.."},
        {"commit": "main"},
        {"dataset_id": "Example"},
        {"timeout_seconds": 0},
        {"timeout_seconds": 301},
        {"timeout_seconds": float("inf")},
        {"timeout_seconds": True},
        {"max_object_bytes": 0},
        {"max_total_bytes": 1.5},
        {"max_attempts": 6},
        {"retry_delay_seconds": 31},
        {"reuse_verified": 1},
    ]
    other = fetch.RegistryFetchOptions("example-owner/other", commit, DATASET_ID)
    (scratch / "large.json").write_bytes(b" " * (1024 * 1024 + 1))

    def plan(change: dict[str, Any]) -> None:
        identity = {"repository": REPOSITORY, "commit": commit, "dataset_id": DATASET_ID}
        chosen = fetch.RegistryFetchOptions(**{**identity, **change})
        fetch.plan_registry_fetch(manifest_path=path, options=chosen)

    results["plan_refusals"] = [_outcome(partial(plan, change)) for change in bad_options] + [
        _outcome(lambda: fetch.plan_registry_fetch(manifest_path=path, options=other)),
        _outcome(
            lambda: fetch.plan_registry_fetch(manifest_path=scratch / "large.json", options=options)
        ),
        _outcome(
            lambda: fetch.plan_registry_fetch(
                manifest_path=scratch / "missing.json", options=options
            )
        ),
    ]
    results["retry_delays"] = [
        _returned(partial(fetch._retry_delay, header, 1, attempt))
        for header, attempt in (
            (None, 0),
            (None, 3),
            (None, 9),
            ("4", 0),
            ("0004", 2),
            ("31", 0),
            ("999", 0),
            ("soon", 1),
        )
    ]
    return results


def cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The ``registry-ingest`` command: defaults, dry run, refusals and its report."""
    cli = modules.cli
    registry = scratch / "registry"
    commit = _checkout(registry, {RAW: RAW_BYTES}, "Example registry")
    path = _write(scratch / "handoff.json", _manifest(commit, [_object(commit, RAW, RAW_BYTES)]))
    fetch_arguments = [
        "--manifest",
        str(path),
        "--fetch",
        "--registry-repository",
        REPOSITORY,
        "--registry-commit",
        commit,
        "--dataset-id",
        DATASET_ID,
    ]
    results: dict[str, Any] = {}
    # Python 3.14 argparse names a program "<python> <argv[0]>" when __main__ has a module
    # spec (a pytest.exe launcher, python -m pytest); without one it uses argv[0] alone, as
    # when these values were frozen.
    main_module = sys.modules["__main__"]
    with (
        _environment(),
        _patched(sys, argv=["example-command"]),
        _patched(main_module, __spec__=None),
    ):
        results["defaults"] = _plain(
            vars(cli._build_parser().parse_args(["--manifest", "m.json", "--fetch"]))
        )
        results["dry_run"] = _captured(lambda: cli.main([*fetch_arguments, "--dry-run"]))
        results["dry_run_limits"] = _captured(
            lambda: cli.main(
                [
                    *fetch_arguments,
                    "--dry-run",
                    "--reuse-verified",
                    "--timeout-seconds",
                    "12.5",
                    "--max-attempts",
                    "3",
                    "--retry-delay-seconds",
                    "2",
                    "--max-object-bytes",
                    "100",
                    "--max-total-bytes",
                    "200",
                ]
            )
        )
        results["refusals"] = [
            _captured(partial(cli.main, arguments))
            for arguments in (
                ["--manifest", str(path), "--registry-root", str(registry), "--dry-run"],
                ["--manifest", str(path), "--registry-root", str(registry), "--max-attempts", "2"],
                ["--manifest", str(path)],
                ["--manifest", str(path), "--fetch", "--unknown", "secret-value"],
                [*fetch_arguments[:-1], "Other-Dataset", "--dry-run"],
                ["--manifest", str(path), "--registry-root", str(scratch / "missing")],
            )
        ]
        with _patched(modules.handoff, datetime=_Clock(), uuid4=_run_id):
            report = _captured(
                lambda: cli.main(
                    [
                        "--manifest",
                        str(path),
                        "--registry-root",
                        str(registry),
                        "--root",
                        str(scratch / "objects"),
                        "--receipt-dir",
                        str(scratch / "receipts"),
                    ]
                )
            )
        document = json.loads(report["stdout"])
        document["receipt_path"] = Path(document["receipt_path"]).relative_to(scratch).as_posix()
        results["ingest"] = {**report, "stdout": document}
    return results


def guard_scenarios(modules: Any, scratch: Path) -> list[str]:
    """Guard files, contention and refusals of ``guard_local_roots``."""
    guard = modules.guard
    log: list[str] = []
    first, second = scratch / "objects", scratch / "nested" / "manifests"

    def files() -> str:
        found = sorted(
            (path.relative_to(scratch).as_posix(), path.stat().st_size)
            for path in scratch.rglob("*")
            if path.is_file()
        )
        return repr(found)

    def attempt(*roots: Path) -> None:
        with guard.guard_local_roots(list(roots)):
            log.append(f"entered {len(roots)}")

    with guard.guard_local_roots([second, first, scratch / "unused" / ".." / "objects"]):
        log.append(files())
        log.append(_outcome(lambda: attempt(first)))
        log.append(_outcome(lambda: attempt(scratch / "other", second)))
        log.append(_outcome(lambda: attempt(scratch / "other")))
    log.append(files())
    log.append(_outcome(lambda: attempt(first, second)))
    (scratch / ".directory.ons-pay-refresh.lock").mkdir()
    try:
        with guard.guard_local_roots([scratch / "directory"]):
            log.append("entered")
    except Exception as error:
        log.append(
            f"{type(error).__name__}: {error} / {type(error.__cause__).__name__}: {error.__cause__}"
        )
    log.append(_outcome(lambda: attempt(Path(scratch.anchor))))
    log.append(
        repr(
            [
                issubclass(guard.LocalRunBusyError, guard.LocalRunGuardError),
                issubclass(guard.LocalRunGuardError, ValueError),
            ]
        )
    )
    log.append(files())
    return log


class _Cursor:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows


class _Database:
    """A PostgreSQL connection stand-in that records every statement and answers the checks.

    ``ledger`` holds the rows of ``dpl_curated.schema_migrations``; ``present`` says whether
    the managed relations exist; ``columns`` answers the catalogue's column query per relation.
    """

    def __init__(self, service: Any, *, present: bool = True, locked: bool = True) -> None:
        self.service = service
        self.present = present
        self.locked = locked
        self.ledger: list[tuple[Any, ...]] = []
        self.autocommit = False
        self.info = SimpleNamespace(transaction_status=0)
        self.log: list[Any] = []

    def execute(self, query: str, params: Any = None) -> _Cursor:
        self.log.append([query, _plain(params)])
        text = " ".join(query.split())
        if text.startswith("SELECT pg_try_advisory_xact_lock"):
            return _Cursor([(self.locked,)])
        if text.startswith("INSERT INTO dpl_curated.schema_migrations"):
            self.ledger.append(tuple(params))
            return _Cursor([])
        if text.startswith("SELECT version, name, sha256"):
            return _Cursor(list(self.ledger))
        if text.startswith("SELECT count(*) FROM unnest"):
            return _Cursor([(4 if self.present else 0,)])
        if text.startswith("SELECT rolname"):
            return _Cursor([("dpl_curated_reader",), ("dpl_curated_writer",)])
        if text.startswith("SELECT a.attname"):
            return _Cursor(self._columns(params[0]))
        if text.startswith("SELECT count(*) FROM pg_catalog.pg_constraint"):
            return _Cursor([(1,)])
        if text.startswith("SELECT has_table_privilege('dpl_curated_reader'"):
            return _Cursor([(True, False, False)])
        if text.startswith("SELECT has_schema_privilege('dpl_curated_reader'"):
            return _Cursor([(True, False)])
        if text.startswith("SELECT has_table_privilege('dpl_curated_writer', %s, %s)"):
            return _Cursor([(True,)])
        if text.startswith("SELECT has_schema_privilege('dpl_curated_writer'"):
            return _Cursor([(True, True, True, False, False, False)])
        return _Cursor([])

    def _columns(self, relation: str) -> list[tuple[Any, ...]]:
        service = self.service
        if relation in service.MANAGED_TABLES:
            return [
                tuple(column)
                for column in service._expected_columns(service.MANAGED_TABLES[relation])
            ]
        if relation == "dpl_curated.publications":
            return [(name, kind, True) for name, kind in service._PUBLICATION_COLUMNS]
        return [
            ("version", "integer", True),
            ("name", "text", True),
            ("sha256", "character(64)", True),
            ("applied_at", "timestamp with time zone", True),
        ]

    def commit(self) -> None:
        self.log.append(["COMMIT", None])

    def rollback(self) -> None:
        self.log.append(["ROLLBACK", None])


def service_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Migrations, the preview, and the statements and reports of verify and apply."""
    service, service_cli = modules.service, modules.service_cli
    results: dict[str, Any] = {
        "migrations": [
            [item.version, item.name, item.sha256, _digest(item.sql), len(item.sql)]
            for item in service.migrations()
        ],
        "bootstrap_sha256": _digest(service._BOOTSTRAP),
        "preview": service.preview_service(),
        "managed_tables": _plain(
            {
                name: [list(column) for column in columns]
                for name, columns in service.MANAGED_TABLES.items()
            }
        ),
    }
    runs: list[Any] = []

    def run(database: _Database, operation: Callable[[Any], Any]) -> None:
        try:
            outcome: Any = operation(database)
        except Exception as error:
            outcome = f"{type(error).__name__}: {error}"
        runs.append([outcome, len(database.log), _digest(json.dumps(database.log))])

    empty = _Database(service, present=False)
    run(empty, service.verify_service)
    database = _Database(service)
    run(database, service.apply_migrations)
    first_apply = list(database.log)
    run(database, service.apply_migrations)
    run(database, service.verify_service)
    changed = _Database(service)
    changed.ledger.append((1, "0001_curated_dataset_service.sql", "0" * 64))
    run(changed, service.apply_migrations)
    run(changed, service.verify_service)
    run(_Database(service, locked=False), service.apply_migrations)
    busy = _Database(service)
    busy.info.transaction_status = 2
    run(busy, service.verify_service)
    automatic = _Database(service)
    automatic.autocommit = True
    run(automatic, service.apply_migrations)
    narrow = {
        "public.ons_pay_geography_year": service.MANAGED_TABLES["public.ons_pay_geography_year"][:3]
    }
    run(_Database(service), lambda connection: service.apply_migrations(connection, tables=narrow))
    results["runs"] = runs
    results["first_apply_statements"] = [
        f"{' '.join(str(query).split())[:60]} | {json.dumps(params)}"
        for query, params in first_apply
    ]

    connections: list[Any] = []

    def connect(dsn: str, **options: Any) -> Any:
        connections.append([dsn, sorted(options.items())])
        ready = _Database(service)
        ready.ledger.extend((item.version, item.name, item.sha256) for item in service.migrations())

        class _Context:
            def __enter__(self) -> _Database:
                return ready

            def __exit__(self, *exc: object) -> None:
                return None

        return _Context()

    stub = ModuleType("psycopg")
    stub.__dict__["connect"] = connect
    saved = sys.modules.get("psycopg")
    sys.modules["psycopg"] = stub
    try:
        dsn = {"DPL_POSTGRES_SERVICE_DSN": "postgresql://example@localhost/example"}
        results["cli"] = [
            _captured(partial(service_cli.main, arguments, environ=environ))
            for arguments, environ in (
                ([], {}),
                (["--verify"], {}),
                (["--apply"], {"DPL_POSTGRES_SERVICE_DSN": " "}),
                (["--apply", "--verify"], {}),
                (["--verify", "--env-file", str(scratch / "missing.env")], {}),
                (["--verify"], dsn),
                (["--apply"], dsn),
            )
        ]
    finally:
        if saved is None:
            del sys.modules["psycopg"]
        else:
            sys.modules["psycopg"] = saved
    results["connections"] = connections
    return results


MIRROR_SCRIPT = '''"""A stand-in for a registry's scripts/mirror_to_r2.py."""
import hashlib
from pathlib import Path


def inventory(root):
    items = []
    for path in sorted((root / "datasets").rglob("*")):
        if path.is_file() and path.name != "catalog.json":
            body = path.read_bytes()
            items.append({
                "dataset_id": path.relative_to(root).parts[1],
                "path": path.relative_to(root).as_posix(),
                "sha256": hashlib.sha256(body).hexdigest(),
                "size": len(body),
            })
    return items


def manifest(items, commit):
    return {"schema_version": 1, "registry_commit": commit, "generated_at": None, "files": items}
'''


# The registry's generated catalogue, listing both dataset folders (the guard of 0.4.1).
CATALOG = b'{"datasets": [{"id": "example-a"}, {"id": "example-b"}], "schema_version": 1}\n'


def inputs_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The inventory, cache and summary that ``registry_ingest_inputs.py`` prepares."""
    inputs = modules.inputs
    first, second = "datasets/example-a/raw/a.csv", "datasets/example-b/derived/b.csv"
    registry = scratch / "registry"
    commit = _checkout(
        registry,
        {
            first: b"a,b\n1,2\n",
            second: b"c\n3\n",
            "datasets/catalog.json": CATALOG,
            "scripts/mirror_to_r2.py": MIRROR_SCRIPT.encode("utf-8"),
        },
        "Example registry",
    )
    platform = scratch / "platform"
    _write(
        platform / "configs" / "example.recipe.json",
        {
            "tables": [
                {"dataset_id": "example-a", "sources": [first]},
                {"dataset_id": "example-b", "sources": [second, first]},
            ]
        },
    )
    job = _write(
        scratch / "example.job.json",
        {"schema_version": 1, "registry_commit": commit, "recipe": "configs/example.recipe.json"},
    )

    def arguments(job_path: Path = job, root: Path = registry) -> list[str]:
        return [
            "--job",
            str(job_path),
            "--registry-root",
            str(root),
            "--platform-root",
            str(platform),
            "--work",
            str(scratch / "work"),
            "--cache-root",
            str(scratch / "cache"),
        ]

    def summary(report: dict[str, Any]) -> dict[str, Any]:
        document = json.loads(report["stdout"])
        for key in ("recipe", "inventory", "catalog", "cache_root"):
            document[key] = Path(document[key]).relative_to(scratch.resolve()).as_posix()
        return {**report, "stdout": document}

    results: dict[str, Any] = {"commit": commit}
    results["first_run"] = summary(_captured(lambda: inputs.main(arguments())))
    inventory = (scratch / "work" / "expected-mirror.json").read_bytes()
    results["inventory"] = inventory.decode("utf-8")
    results["inventory_sha256"] = _digest(inventory)
    results["cache"] = sorted(
        [path.relative_to(scratch).as_posix(), _digest(path.read_bytes())]
        for path in (scratch / "cache").rglob("*")
        if path.is_file()
    )
    results["second_run"] = summary(_captured(lambda: inputs.main(arguments())))
    bad = scratch / "bad.job.json"
    jobs: list[Any] = [
        {"schema_version": 1, "registry_commit": commit},
        {"schema_version": True, "registry_commit": commit, "recipe": "r"},
        {"schema_version": 1, "registry_commit": "main", "recipe": "r"},
        {"schema_version": 1, "registry_commit": commit, "recipe": 3},
        [],
    ]
    results["job_refusals"] = [
        _outcome(partial(inputs.read_job, _write(bad, job))).replace(str(bad), "<job>")
        for job in jobs
    ]
    refusals = []
    elsewhere = _write(
        scratch / "elsewhere.job.json",
        {"schema_version": 1, "registry_commit": "b" * 40, "recipe": "configs/example.recipe.json"},
    )
    refusals.append(_outcome(lambda: inputs.main(arguments(elsewhere))))
    _write(
        platform / "configs" / "unknown.recipe.json",
        {"tables": [{"dataset_id": "x", "sources": ["datasets/x.csv"]}]},
    )
    unknown = _write(
        scratch / "unknown.job.json",
        {"schema_version": 1, "registry_commit": commit, "recipe": "configs/unknown.recipe.json"},
    )
    refusals.append(_outcome(lambda: inputs.main(arguments(unknown))))
    (registry / "datasets" / "untracked.csv").write_bytes(b"x\n")
    refusals.append(_outcome(lambda: inputs.main(arguments())))
    (registry / "datasets" / "untracked.csv").unlink()
    (registry / first).write_bytes(b"a,b\n1,9\n")
    refusals.append(_outcome(lambda: inputs.main(arguments())))
    # A registry commit whose catalogue predates one of its dataset folders (0.4.1).
    stale = scratch / "stale-registry"
    stale_commit = _checkout(
        stale,
        {
            first: b"a,b\n1,2\n",
            second: b"c\n3\n",
            "datasets/catalog.json": b'{"datasets": [{"id": "example-a"}], "schema_version": 1}\n',
            "scripts/mirror_to_r2.py": MIRROR_SCRIPT.encode("utf-8"),
        },
        "Example registry",
    )
    stale_job = _write(
        scratch / "stale.job.json",
        {
            "schema_version": 1,
            "registry_commit": stale_commit,
            "recipe": "configs/example.recipe.json",
        },
    )
    refusals.append(
        _outcome(lambda: inputs.main(arguments(stale_job, stale))).replace(stale_commit, "<stale>")
    )
    results["refusals"] = [line.replace(commit, "<commit>") for line in refusals]
    return results


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own empty directory under ``scratch``."""
    results: dict[str, Any] = {}
    for name, scenario in (
        ("handoff", handoff_scenarios),
        ("fetch", fetch_scenarios),
        ("cli", cli_scenarios),
        ("guard", guard_scenarios),
        ("service", service_scenarios),
        ("inputs", inputs_scenarios),
    ):
        directory = scratch / name
        directory.mkdir()
        results[name] = scenario(modules, directory)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT; the inputs
# group from the lab at INPUTS_COMMIT.

FROZEN: dict[str, Any] = {
    "cli": {
        "defaults": {
            "backend": "local",
            "bucket": "data-platform-lab",
            "dataset_id": None,
            "dry_run": False,
            "endpoint_url": None,
            "fetch": True,
            "key_prefix": "",
            "manifest": "m.json",
            "max_attempts": None,
            "max_object_bytes": None,
            "max_total_bytes": None,
            "receipt_dir": "../data/manifests",
            "region": None,
            "registry_commit": None,
            "registry_repository": None,
            "registry_root": None,
            "retry_delay_seconds": None,
            "reuse_verified": None,
            "root": "../data/object-store",
            "timeout_seconds": None,
        },
        "dry_run": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "registry_fetch_plan",\n'
                '  "dataset_id": "example-events",\n'
                '  "registry": {\n'
                '    "repository": "example-owner/example-registry",\n'
                '    "commit": "f0e4f3d585e61499a7ac93c54b3553130b3e3c3b"\n'
                "  },\n"
                '  "objects": 1,\n'
                '  "known_source_bytes": 25,\n'
                '  "unknown_sizes": 0,\n'
                '  "timeout_seconds": 30,\n'
                '  "max_attempts": 1,\n'
                '  "retry_delay_seconds": 1,\n'
                '  "max_object_bytes": 16777216,\n'
                '  "max_total_bytes": 67108864\n'
                "}\n"
            ),
        },
        "dry_run_limits": {
            "status": 0,
            "stderr": "",
            "stdout": (
                "{\n"
                '  "schema_version": 1,\n'
                '  "operation": "registry_fetch_plan",\n'
                '  "dataset_id": "example-events",\n'
                '  "registry": {\n'
                '    "repository": "example-owner/example-registry",\n'
                '    "commit": "f0e4f3d585e61499a7ac93c54b3553130b3e3c3b"\n'
                "  },\n"
                '  "objects": 1,\n'
                '  "known_source_bytes": 25,\n'
                '  "unknown_sizes": 0,\n'
                '  "timeout_seconds": 12.5,\n'
                '  "max_attempts": 3,\n'
                '  "retry_delay_seconds": 2.0,\n'
                '  "max_object_bytes": 100,\n'
                '  "max_total_bytes": 200,\n'
                '  "reuse_verified": true\n'
                "}\n"
            ),
        },
        "ingest": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "bytes_verified": 25,
                "dataset_id": "example-events",
                "files_published": 1,
                "files_reused": 0,
                "receipt_path": (
                    "receipts/registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json"
                ),
                "run_id": "0123456789abcdef0123456789abcdef",
            },
        },
        "refusals": [
            {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Fetch '
                    'selection, limits and --dry-run require --fetch."}}\n'
                ),
            },
            {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Fetch '
                    'selection, limits and --dry-run require --fetch."}}\n'
                ),
            },
            {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                    'missing arguments; use example-command --help."}}\n'
                ),
            },
            {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Invalid or '
                    'missing arguments; use example-command --help."}}\n'
                ),
            },
            {
                "status": 2,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "invalid_arguments", "message": "Fetch '
                    'requires a valid repository, full commit and dataset ID."}}\n'
                ),
            },
            {
                "status": 1,
                "stderr": "",
                "stdout": (
                    '{"error": {"code": "ingestion_error", "message": "Registry '
                    'ingestion did not complete."}}\n'
                ),
            },
        ],
    },
    "fetch": {
        "fetch_refusals": [
            "HandoffError: Encoded HTTP responses are not accepted for pinned source bytes.",
            "HandoffError: Fetch requires an unchanged URL and a complete HTTP 200 response.",
            "HandoffError: Fetch requires an unchanged URL and a complete HTTP 200 response.",
            "HandoffError: Invalid HTTP response byte count.",
            "HandoffError: HTTP response byte count differs from the source or budget.",
            "HandoffError: source checksum mismatch: datasets/example-events/raw/events.csv",
            "HandoffError: Server retry delay exceeds the 30 second wait limit.",
            "HandoffError: Registry HTTP fetch failed.",
            "HandoffError: Registry source transfer failed.",
            "HandoffError: Registry source transfer failed.",
            "HandoffError: Declared source sizes exceed the fetch byte limits.",
            "HandoffError: Source exceeds the remaining fetch byte budget.",
            "HandoffError: handoff differs from the planned manifest SHA-256",
        ],
        "https": {
            "bytes_verified": 34,
            "dataset_id": "example-events",
            "files_published": 2,
            "files_reused": 0,
            "receipt": "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
            "run_id": "0123456789abcdef0123456789abcdef",
        },
        "https_receipt": (
            "{\n"
            '  "bytes_verified": 34,\n'
            '  "citation": "Example publisher, Example events (2026)",\n'
            '  "created_at": "2026-12-07T12:00:01.500000+00:00",\n'
            '  "dataset_id": "example-events",\n'
            '  "duration_seconds": 1.5,\n'
            '  "fetch_statistics": {\n'
            '    "attempts": 2,\n'
            '    "downloaded_bytes": 34,\n'
            '    "retries": 0\n'
            "  },\n"
            '  "files_published": 2,\n'
            '  "files_reused": 0,\n'
            '  "license_name": "CC0-1.0",\n'
            '  "license_url": "https://creativecommons.org/publicdomain/zero/'
            '1.0/",\n'
            '  "lifecycle_status": "active",\n'
            '  "manifest_sha256": '
            '"464d1e7148e26fcf9056e8f2081ca78b28c520c20ebcdd5f278bf3e4258c1648",\n'
            '  "manifest_version": 1,\n'
            '  "objects": [\n'
            "    {\n"
            '      "destination_uri": '
            '"blob:///canonical/example-events/fbfef6f2c5815725e484994dd5ca09'
            'efc633f7f5ca9f44b57749f189797b0e8e/raw/events.csv",\n'
            '      "format": "csv",\n'
            '      "role": "raw",\n'
            '      "sha256": "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b'
            '57749f189797b0e8e",\n'
            '      "size_bytes": 25,\n'
            '      "source_path": "datasets/example-events/raw/events.csv",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/d"
            'atasets/example-events/raw/events.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7'
            'f5ca9f44b57749f189797b0e8e/raw/events.csv"\n'
            "    },\n"
            "    {\n"
            '      "destination_uri": '
            '"blob:///canonical/example-events/4220559847aefa4b474e0ff16938bf'
            '46aa502e9b12f54302f01e0c9700f265a0/derived/summary.csv",\n'
            '      "format": "csv",\n'
            '      "role": "derived",\n'
            '      "sha256": "4220559847aefa4b474e0ff16938bf46aa502e9b12f5430'
            '2f01e0c9700f265a0",\n'
            '      "size_bytes": 9,\n'
            '      "source_path": "datasets/example-events/derived/summary.csv",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/d"
            'atasets/example-events/derived/summary.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e'
            '9b12f54302f01e0c9700f265a0/derived/summary.csv"\n'
            "    }\n"
            "  ],\n"
            '  "pipeline_name": "registry_handoff_ingestion",\n'
            '  "plan_locally_verified": false,\n'
            '  "registry": {\n'
            '    "commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
            '    "repository": "example-owner/example-registry"\n'
            "  },\n"
            '  "run_id": "0123456789abcdef0123456789abcdef",\n'
            '  "source": {\n'
            '    "publisher": "Example publisher",\n'
            '    "retrieved_at": "2026-11-30",\n'
            '    "snapshot": "2026-11",\n'
            '    "url": "https://example.org/events"\n'
            "  },\n"
            '  "source_transport": "https",\n'
            '  "started_at": "2026-12-07T12:00:00+00:00",\n'
            '  "status": "success",\n'
            '  "title": "Example events"\n'
            "}\n"
        ),
        "https_requests": [
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/raw/events.csv"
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
                30,
            ],
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/derived/summary.csv"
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
                30,
            ],
        ],
        "plan": {
            "citation": "Example publisher, Example events (2026)",
            "commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "dataset_id": "example-events",
            "license_name": "CC0-1.0",
            "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
            "lifecycle_status": "active",
            "objects": [
                {
                    "format": "csv",
                    "role": "raw",
                    "sha256": "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b57749f189797b0e8e",
                    "size_bytes": 25,
                    "source_path": "datasets/example-events/raw/events.csv",
                    "source_uri": (
                        "https://raw.githubusercontent.com/example-owner/example-registry"
                        "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                        "s/raw/events.csv"
                    ),
                    "storage_key": (
                        "canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7f"
                        "5ca9f44b57749f189797b0e8e/raw/events.csv"
                    ),
                },
                {
                    "format": "csv",
                    "role": "derived",
                    "sha256": "4220559847aefa4b474e0ff16938bf46aa502e9b12f54302f01e0c9700f265a0",
                    "size_bytes": None,
                    "source_path": "datasets/example-events/derived/summary.csv",
                    "source_uri": (
                        "https://raw.githubusercontent.com/example-owner/example-registry"
                        "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                        "s/derived/summary.csv"
                    ),
                    "storage_key": (
                        "canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e9"
                        "b12f54302f01e0c9700f265a0/derived/summary.csv"
                    ),
                },
            ],
            "plan_locally_verified": False,
            "repository": "example-owner/example-registry",
            "retrieved_at": "2026-11-30",
            "source_publisher": "Example publisher",
            "source_snapshot": "2026-11",
            "source_url": "https://example.org/events",
            "title": "Example events",
        },
        "plan_refusals": [
            "HandoffError: Fetch requires a valid repository, full commit and dataset ID.",
            "HandoffError: Fetch requires a valid repository, full commit and dataset ID.",
            "HandoffError: Fetch requires a valid repository, full commit and dataset ID.",
            "HandoffError: Fetch timeout must be positive finite seconds, at most 300.",
            "HandoffError: Fetch timeout must be positive finite seconds, at most 300.",
            "HandoffError: Fetch timeout must be positive finite seconds, at most 300.",
            "HandoffError: Fetch timeout must be positive finite seconds, at most 300.",
            "HandoffError: Fetch byte limits must be positive integers.",
            "HandoffError: Fetch byte limits must be positive integers.",
            "HandoffError: Fetch max attempts must be an integer from 1 to 5.",
            "HandoffError: Fetch retry delay must be positive finite seconds, at most 30.",
            "HandoffError: Fetch reuse_verified must be a boolean.",
            "HandoffError: Handoff differs from the independently selected source identity.",
            "HandoffError: Fetch manifest exceeds the 1 MiB limit.",
            "HandoffError: Cannot read a valid fetch manifest.",
        ],
        "retried": {
            "bytes_verified": 34,
            "dataset_id": "example-events",
            "files_published": 2,
            "files_reused": 0,
            "receipt": "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
            "run_id": "0123456789abcdef0123456789abcdef",
        },
        "retried_receipt": (
            "{\n"
            '  "bytes_verified": 34,\n'
            '  "citation": "Example publisher, Example events (2026)",\n'
            '  "created_at": "2026-12-07T12:00:01.500000+00:00",\n'
            '  "dataset_id": "example-events",\n'
            '  "duration_seconds": 1.5,\n'
            '  "fetch_statistics": {\n'
            '    "attempts": 4,\n'
            '    "downloaded_bytes": 34,\n'
            '    "retries": 2\n'
            "  },\n"
            '  "files_published": 2,\n'
            '  "files_reused": 0,\n'
            '  "license_name": "CC0-1.0",\n'
            '  "license_url": "https://creativecommons.org/publicdomain/zero/'
            '1.0/",\n'
            '  "lifecycle_status": "active",\n'
            '  "manifest_sha256": '
            '"464d1e7148e26fcf9056e8f2081ca78b28c520c20ebcdd5f278bf3e4258c1648",\n'
            '  "manifest_version": 1,\n'
            '  "objects": [\n'
            "    {\n"
            '      "destination_uri": '
            '"blob:///canonical/example-events/fbfef6f2c5815725e484994dd5ca09'
            'efc633f7f5ca9f44b57749f189797b0e8e/raw/events.csv",\n'
            '      "format": "csv",\n'
            '      "role": "raw",\n'
            '      "sha256": "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b'
            '57749f189797b0e8e",\n'
            '      "size_bytes": 25,\n'
            '      "source_path": "datasets/example-events/raw/events.csv",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/d"
            'atasets/example-events/raw/events.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7'
            'f5ca9f44b57749f189797b0e8e/raw/events.csv"\n'
            "    },\n"
            "    {\n"
            '      "destination_uri": '
            '"blob:///canonical/example-events/4220559847aefa4b474e0ff16938bf'
            '46aa502e9b12f54302f01e0c9700f265a0/derived/summary.csv",\n'
            '      "format": "csv",\n'
            '      "role": "derived",\n'
            '      "sha256": "4220559847aefa4b474e0ff16938bf46aa502e9b12f5430'
            '2f01e0c9700f265a0",\n'
            '      "size_bytes": 9,\n'
            '      "source_path": "datasets/example-events/derived/summary.csv",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/d"
            'atasets/example-events/derived/summary.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e'
            '9b12f54302f01e0c9700f265a0/derived/summary.csv"\n'
            "    }\n"
            "  ],\n"
            '  "pipeline_name": "registry_handoff_ingestion",\n'
            '  "plan_locally_verified": false,\n'
            '  "registry": {\n'
            '    "commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
            '    "repository": "example-owner/example-registry"\n'
            "  },\n"
            '  "run_id": "0123456789abcdef0123456789abcdef",\n'
            '  "source": {\n'
            '    "publisher": "Example publisher",\n'
            '    "retrieved_at": "2026-11-30",\n'
            '    "snapshot": "2026-11",\n'
            '    "url": "https://example.org/events"\n'
            "  },\n"
            '  "source_transport": "https",\n'
            '  "started_at": "2026-12-07T12:00:00+00:00",\n'
            '  "status": "success",\n'
            '  "title": "Example events"\n'
            "}\n"
        ),
        "retried_requests": [
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/raw/events.csv"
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
                30,
            ],
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/raw/events.csv"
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
                30,
            ],
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/derived/summary.csv"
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
                30,
            ],
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/derived/summary.csv"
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
                30,
            ],
        ],
        "retry_delays": [
            "1",
            "8",
            "30",
            "4.0",
            "4",
            "HandoffError: Server retry delay exceeds the 30 second wait limit.",
            "HandoffError: Server retry delay exceeds the 30 second wait limit.",
            "2",
        ],
        "reused": {
            "bytes_verified": 34,
            "dataset_id": "example-events",
            "files_published": 1,
            "files_reused": 1,
            "receipt": "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
            "run_id": "0123456789abcdef0123456789abcdef",
        },
        "reused_receipt": (
            "{\n"
            '  "bytes_verified": 34,\n'
            '  "citation": "Example publisher, Example events (2026)",\n'
            '  "created_at": "2026-12-07T12:00:01.500000+00:00",\n'
            '  "dataset_id": "example-events",\n'
            '  "duration_seconds": 1.5,\n'
            '  "fetch_statistics": {\n'
            '    "attempts": 1,\n'
            '    "cached_bytes": 25,\n'
            '    "cached_objects": 1,\n'
            '    "downloaded_bytes": 9,\n'
            '    "retries": 0\n'
            "  },\n"
            '  "files_published": 1,\n'
            '  "files_reused": 1,\n'
            '  "license_name": "CC0-1.0",\n'
            '  "license_url": "https://creativecommons.org/publicdomain/zero/'
            '1.0/",\n'
            '  "lifecycle_status": "active",\n'
            '  "manifest_sha256": '
            '"464d1e7148e26fcf9056e8f2081ca78b28c520c20ebcdd5f278bf3e4258c1648",\n'
            '  "manifest_version": 1,\n'
            '  "objects": [\n'
            "    {\n"
            '      "destination_uri": '
            '"blob:///canonical/example-events/fbfef6f2c5815725e484994dd5ca09'
            'efc633f7f5ca9f44b57749f189797b0e8e/raw/events.csv",\n'
            '      "format": "csv",\n'
            '      "role": "raw",\n'
            '      "sha256": "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b'
            '57749f189797b0e8e",\n'
            '      "size_bytes": 25,\n'
            '      "source_path": "datasets/example-events/raw/events.csv",\n'
            '      "source_transport": "verified_store",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/d"
            'atasets/example-events/raw/events.csv",\n'
            '      "status": "reused",\n'
            '      "storage_key": '
            '"canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7'
            'f5ca9f44b57749f189797b0e8e/raw/events.csv"\n'
            "    },\n"
            "    {\n"
            '      "destination_uri": '
            '"blob:///canonical/example-events/4220559847aefa4b474e0ff16938bf'
            '46aa502e9b12f54302f01e0c9700f265a0/derived/summary.csv",\n'
            '      "format": "csv",\n'
            '      "role": "derived",\n'
            '      "sha256": "4220559847aefa4b474e0ff16938bf46aa502e9b12f5430'
            '2f01e0c9700f265a0",\n'
            '      "size_bytes": 9,\n'
            '      "source_path": "datasets/example-events/derived/summary.csv",\n'
            '      "source_transport": "https",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/d"
            'atasets/example-events/derived/summary.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e'
            '9b12f54302f01e0c9700f265a0/derived/summary.csv"\n'
            "    }\n"
            "  ],\n"
            '  "pipeline_name": "registry_handoff_ingestion",\n'
            '  "plan_locally_verified": false,\n'
            '  "registry": {\n'
            '    "commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n'
            '    "repository": "example-owner/example-registry"\n'
            "  },\n"
            '  "run_id": "0123456789abcdef0123456789abcdef",\n'
            '  "source": {\n'
            '    "publisher": "Example publisher",\n'
            '    "retrieved_at": "2026-11-30",\n'
            '    "snapshot": "2026-11",\n'
            '    "url": "https://example.org/events"\n'
            "  },\n"
            '  "source_transport": "https_or_verified_store",\n'
            '  "started_at": "2026-12-07T12:00:00+00:00",\n'
            '  "status": "success",\n'
            '  "title": "Example events"\n'
            "}\n"
        ),
        "reused_requests": [
            [
                (
                    "https://raw.githubusercontent.com/example-owner/example-registry"
                    "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/datasets/example-event"
                    "s/derived/summary.csv"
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
                30,
            ],
        ],
        "sleeps": [
            2.0,
            0.5,
        ],
    },
    "guard": [
        "[('.objects.ons-pay-refresh.lock', 0), ('nested/.manifests.ons-pay-refresh.lock', 0)]",
        "LocalRunBusyError: A destination is already in use.",
        "LocalRunBusyError: A destination is already in use.",
        "entered 1",
        "ok",
        (
            "[('.objects.ons-pay-refresh.lock', 0), "
            "('.other.ons-pay-refresh.lock', 0), "
            "('nested/.manifests.ons-pay-refresh.lock', 0)]"
        ),
        "entered 2",
        "ok",
        (
            "LocalRunGuardError: Unable to open destination guard. / "
            "LocalRunGuardError: Destination guard must be a regular file "
            "with one link."
        ),
        "LocalRunGuardError: Unable to open destination guard.",
        "[True, True]",
        (
            "[('.objects.ons-pay-refresh.lock', 0), "
            "('.other.ons-pay-refresh.lock', 0), "
            "('nested/.manifests.ons-pay-refresh.lock', 0)]"
        ),
    ],
    "handoff": {
        "commit": "d96f4d6a3163478b3af1bbfa1a5bc43406d44816",
        "ingest_refusals": [
            "HandoffError: handoff differs from the planned manifest SHA-256",
            "HandoffError: handoff differs from the planned manifest SHA-256",
            "HandoffError: receipt directory must be outside the canonical registry",
            "HandoffError: destination store must be outside the canonical registry",
            (
                "HandoffError: existing destination is corrupt: "
                "canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7f"
                "5ca9f44b57749f189797b0e8e/raw/events.csv"
            ),
            "HandoffError: handoff must be valid UTF-8 JSON",
            "HandoffError: registry checkout root/HEAD differs from the handoff's pinned commit",
            "HandoffError: source checksum mismatch: datasets/example-events/raw/events.csv",
            (
                "HandoffError: source differs from its pinned Git blob: "
                "datasets/example-events/raw/events.csv"
            ),
        ],
        "local_first": {
            "bytes_verified": 34,
            "dataset_id": "example-events",
            "files_published": 2,
            "files_reused": 0,
            "receipt": "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
            "run_id": "0123456789abcdef0123456789abcdef",
        },
        "local_first_receipt": (
            "{\n"
            '  "bytes_verified": 34,\n'
            '  "citation": "Example publisher, Example events (2026)",\n'
            '  "created_at": "2026-12-07T12:00:01.500000+00:00",\n'
            '  "dataset_id": "example-events",\n'
            '  "duration_seconds": 1.5,\n'
            '  "files_published": 2,\n'
            '  "files_reused": 0,\n'
            '  "license_name": "CC0-1.0",\n'
            '  "license_url": "https://creativecommons.org/publicdomain/zero/'
            '1.0/",\n'
            '  "lifecycle_status": "active",\n'
            '  "manifest_sha256": '
            '"0aec6600738651aa445dba68f6bd639362ded7d9c0634742ca41fe8b95ec7643",\n'
            '  "manifest_version": 1,\n'
            '  "objects": [\n'
            "    {\n"
            '      "destination_uri": '
            '"file:///root0/canonical/example-events/fbfef6f2c5815725e484994d'
            'd5ca09efc633f7f5ca9f44b57749f189797b0e8e/raw/events.csv",\n'
            '      "format": "csv",\n'
            '      "role": "raw",\n'
            '      "sha256": "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b'
            '57749f189797b0e8e",\n'
            '      "size_bytes": 25,\n'
            '      "source_path": "datasets/example-events/raw/events.csv",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/d96f4d6a3163478b3af1bbfa1a5bc43406d44816/d"
            'atasets/example-events/raw/events.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7'
            'f5ca9f44b57749f189797b0e8e/raw/events.csv"\n'
            "    },\n"
            "    {\n"
            '      "destination_uri": '
            '"file:///root0/canonical/example-events/4220559847aefa4b474e0ff1'
            '6938bf46aa502e9b12f54302f01e0c9700f265a0/derived/summary.csv",\n'
            '      "format": "csv",\n'
            '      "role": "derived",\n'
            '      "sha256": "4220559847aefa4b474e0ff16938bf46aa502e9b12f5430'
            '2f01e0c9700f265a0",\n'
            '      "size_bytes": 9,\n'
            '      "source_path": "datasets/example-events/derived/summary.csv",\n'
            '      "source_uri": "https://raw.githubusercontent.com/example-o'
            "wner/example-registry/d96f4d6a3163478b3af1bbfa1a5bc43406d44816/d"
            'atasets/example-events/derived/summary.csv",\n'
            '      "status": "published",\n'
            '      "storage_key": '
            '"canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e'
            '9b12f54302f01e0c9700f265a0/derived/summary.csv"\n'
            "    }\n"
            "  ],\n"
            '  "pipeline_name": "registry_handoff_ingestion",\n'
            '  "plan_locally_verified": true,\n'
            '  "registry": {\n'
            '    "commit": "d96f4d6a3163478b3af1bbfa1a5bc43406d44816",\n'
            '    "repository": "example-owner/example-registry"\n'
            "  },\n"
            '  "run_id": "0123456789abcdef0123456789abcdef",\n'
            '  "source": {\n'
            '    "publisher": "Example publisher",\n'
            '    "retrieved_at": "2026-11-30",\n'
            '    "snapshot": "2026-11",\n'
            '    "url": "https://example.org/events"\n'
            "  },\n"
            '  "started_at": "2026-12-07T12:00:00+00:00",\n'
            '  "status": "success",\n'
            '  "title": "Example events"\n'
            "}\n"
        ),
        "local_rerun": {
            "bytes_verified": 34,
            "dataset_id": "example-events",
            "files_published": 0,
            "files_reused": 2,
            "receipt": "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
            "run_id": "0123456789abcdef0123456789abcdef",
        },
        "local_rerun_receipt_sha256": (
            "7c4b17983750e5f6096019155f4fbb8a631b4c39a12e1cf49608a940bd3ebebf"
        ),
        "manifest_sha256": "0aec6600738651aa445dba68f6bd639362ded7d9c0634742ca41fe8b95ec7643",
        "other_receipt_sha256": "941a298303a28932697fb86153d4ea6f32fcb4854d99e059b6a6522e9e39fa55",
        "parse_refusals": [
            "HandoffError: handoff must be a JSON object",
            "HandoffError: handoff missing fields: citation, title",
            "HandoffError: only handoff manifest_version 1 is supported",
            "HandoffError: only handoff manifest_version 1 is supported",
            "HandoffError: invalid canonical dataset ID",
            "HandoffError: handoff.dataset_id must be non-empty text",
            "HandoffError: unrecognized lifecycle_status",
            "HandoffError: local_bytes_verified must be a boolean",
            "HandoffError: registry must pin a GitHub owner/repo and full lowercase Git SHA",
            "HandoffError: registry must pin a GitHub owner/repo and full lowercase Git SHA",
            "HandoffError: registry missing fields: commit",
            "HandoffError: canonical object ingestion requires redistribution=allowed",
            "HandoffError: source.publisher must be non-empty text",
            "HandoffError: handoff.objects must be a non-empty array",
            "HandoffError: handoff.objects must be a non-empty array",
            "HandoffError: objects[0]: invalid SHA-256 or object role",
            "HandoffError: objects[0]: invalid SHA-256 or object role",
            "HandoffError: objects[0]: source_path must be within its canonical dataset role",
            "HandoffError: objects[0]: source_path must be within its canonical dataset role",
            "HandoffError: objects[0]: source_path must be within its canonical dataset role",
            "HandoffError: objects[0]: storage_key does not match the content address",
            "HandoffError: objects[0]: source_uri does not match the pinned source",
            "HandoffError: objects[0]: size_bytes must be a non-negative integer or null",
            "HandoffError: objects[0]: size_bytes must be a non-negative integer or null",
            "HandoffError: locally verified handoffs require size_bytes for each object",
            "HandoffError: objects[0].format must be non-empty text",
            "HandoffError: objects[2]: duplicate source_path or storage_key",
        ],
        "plan": {
            "citation": "Example publisher, Example events (2026)",
            "commit": "d96f4d6a3163478b3af1bbfa1a5bc43406d44816",
            "dataset_id": "example-events",
            "license_name": "CC0-1.0",
            "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
            "lifecycle_status": "active",
            "objects": [
                {
                    "format": "csv",
                    "role": "raw",
                    "sha256": "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b57749f189797b0e8e",
                    "size_bytes": 25,
                    "source_path": "datasets/example-events/raw/events.csv",
                    "source_uri": (
                        "https://raw.githubusercontent.com/example-owner/example-registry"
                        "/d96f4d6a3163478b3af1bbfa1a5bc43406d44816/datasets/example-event"
                        "s/raw/events.csv"
                    ),
                    "storage_key": (
                        "canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7f"
                        "5ca9f44b57749f189797b0e8e/raw/events.csv"
                    ),
                },
                {
                    "format": "csv",
                    "role": "derived",
                    "sha256": "4220559847aefa4b474e0ff16938bf46aa502e9b12f54302f01e0c9700f265a0",
                    "size_bytes": 9,
                    "source_path": "datasets/example-events/derived/summary.csv",
                    "source_uri": (
                        "https://raw.githubusercontent.com/example-owner/example-registry"
                        "/d96f4d6a3163478b3af1bbfa1a5bc43406d44816/datasets/example-event"
                        "s/derived/summary.csv"
                    ),
                    "storage_key": (
                        "canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e9"
                        "b12f54302f01e0c9700f265a0/derived/summary.csv"
                    ),
                },
            ],
            "plan_locally_verified": True,
            "repository": "example-owner/example-registry",
            "retrieved_at": "2026-11-30",
            "source_publisher": "Example publisher",
            "source_snapshot": "2026-11",
            "source_url": "https://example.org/events",
            "title": "Example events",
        },
        "receipt_files": [
            "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
        ],
        "refused_receipts": [],
        "s3": {
            "bytes_verified": 34,
            "dataset_id": "example-events",
            "files_published": 2,
            "files_reused": 0,
            "receipt": "registry_handoff_ingestion_0123456789abcdef0123456789abcdef.json",
            "run_id": "0123456789abcdef0123456789abcdef",
        },
        "s3_keys": [
            (
                "example-prefix/canonical/example-events/4220559847aefa4b474e0ff1"
                "6938bf46aa502e9b12f54302f01e0c9700f265a0/derived/summary.csv"
            ),
            (
                "example-prefix/canonical/example-events/fbfef6f2c5815725e484994d"
                "d5ca09efc633f7f5ca9f44b57749f189797b0e8e/raw/events.csv"
            ),
        ],
        "s3_receipt_sha256": "7a2d5d1eec6008d09fd6e9e7c4fa73c3f7811be723e239241e4bb71934badc68",
        "stored": [
            [
                (
                    "canonical/example-events/4220559847aefa4b474e0ff16938bf46aa502e9"
                    "b12f54302f01e0c9700f265a0/derived/summary.csv"
                ),
                "4220559847aefa4b474e0ff16938bf46aa502e9b12f54302f01e0c9700f265a0",
            ],
            [
                (
                    "canonical/example-events/fbfef6f2c5815725e484994dd5ca09efc633f7f"
                    "5ca9f44b57749f189797b0e8e/raw/events.csv"
                ),
                "fbfef6f2c5815725e484994dd5ca09efc633f7f5ca9f44b57749f189797b0e8e",
            ],
        ],
        "unsized_receipt_sha256": (
            "8e5917deb325120ad4d5e50955bd11ec2a7847e05d45b443062418e7de93479c"
        ),
    },
    "inputs": {
        "cache": [
            [
                "cache/sha256/492d5ea496056f1a6a6592241032fab764c321596317930b4fa0e1e8bc3b7470",
                "492d5ea496056f1a6a6592241032fab764c321596317930b4fa0e1e8bc3b7470",
            ],
            [
                "cache/sha256/d1be73dc2616aa33014f8fae6fc749ad137a3502419ea329c83335971d925094",
                "d1be73dc2616aa33014f8fae6fc749ad137a3502419ea329c83335971d925094",
            ],
        ],
        "commit": "2f5da7a407af246303058ff08e4b0e136b1a4df5",
        "first_run": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "cache_root": "cache",
                "catalog": "registry/datasets/catalog.json",
                "inventory": "work/expected-mirror.json",
                "inventory_files": 2,
                "recipe": "platform/configs/example.recipe.json",
                "registry_commit": "2f5da7a407af246303058ff08e4b0e136b1a4df5",
                "seeded": 2,
                "tables": [
                    "example-a",
                    "example-b",
                ],
            },
        },
        "inventory": (
            '{"files": [{"dataset_id": "example-a", "path": "datasets/example'
            '-a/raw/a.csv", "sha256": "492d5ea496056f1a6a6592241032fab764c321'
            '596317930b4fa0e1e8bc3b7470", "size": 8}, {"dataset_id": "example'
            '-b", "path": "datasets/example-b/derived/b.csv", "sha256": "d1be'
            '73dc2616aa33014f8fae6fc749ad137a3502419ea329c83335971d925094", "'
            'size": 4}], "generated_at": "2026-01-01T00:00:00+00:00", "regist'
            'ry_commit": "2f5da7a407af246303058ff08e4b0e136b1a4df5", "schema_'
            'version": 1}'
        ),
        "inventory_sha256": "169e663b06d6dbba481c2c96eec1cffa3c127a9b971cac9888df0be6bb582d0f",
        "job_refusals": [
            (
                "SystemExit: <job>: expected schema_version 1, a full registry_co"
                "mmit and a recipe path"
            ),
            (
                "SystemExit: <job>: expected schema_version 1, a full registry_co"
                "mmit and a recipe path"
            ),
            (
                "SystemExit: <job>: expected schema_version 1, a full registry_co"
                "mmit and a recipe path"
            ),
            (
                "SystemExit: <job>: expected schema_version 1, a full registry_co"
                "mmit and a recipe path"
            ),
            (
                "SystemExit: <job>: expected schema_version 1, a full registry_co"
                "mmit and a recipe path"
            ),
        ],
        "refusals": [
            "SystemExit: Registry checkout is not at bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "SystemExit: datasets/x.csv is not a canonical file at <commit>",
            "SystemExit: Registry checkout has local changes",
            "SystemExit: Registry checkout has local changes",
            (
                "SystemExit: datasets/catalog.json at <stale> does not match the "
                "dataset folders (not listed: example-b; listed without files: no"
                "ne). Pin a registry main commit from after Actions committed 'Re"
                "generate registry catalogues and reports'."
            ),
        ],
        "second_run": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "cache_root": "cache",
                "catalog": "registry/datasets/catalog.json",
                "inventory": "work/expected-mirror.json",
                "inventory_files": 2,
                "recipe": "platform/configs/example.recipe.json",
                "registry_commit": "2f5da7a407af246303058ff08e4b0e136b1a4df5",
                "seeded": 0,
                "tables": [
                    "example-a",
                    "example-b",
                ],
            },
        },
    },
    "service": {
        "bootstrap_sha256": "fbeb245463397fabb7512e73da554fc63ee075d76f9650f7f55431fe83f09354",
        "cli": [
            {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "operation": "preview",\n'
                    '  "writes": false,\n'
                    '  "migrations": [\n'
                    "    {\n"
                    '      "version": 1,\n'
                    '      "name": "0001_curated_dataset_service.sql",\n'
                    '      "sha256": "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20dc'
                    'f25364e31f1ae1889"\n'
                    "    }\n"
                    "  ],\n"
                    '  "roles": [\n'
                    '    "dpl_curated_reader",\n'
                    '    "dpl_curated_writer"\n'
                    "  ],\n"
                    '  "relations": [\n'
                    '    "public.ons_pay_geography_year",\n'
                    '    "public.ons_pay_local_authority_yoy",\n'
                    '    "dpl_curated.publications",\n'
                    '    "dpl_curated.schema_migrations"\n'
                    "  ]\n"
                    "}\n"
                ),
            },
            {
                "status": 2,
                "stderr": (
                    "Set DPL_POSTGRES_SERVICE_DSN or provide an unpooled Neon URL "
                    "with --env-file.\n"
                ),
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": (
                    "Set DPL_POSTGRES_SERVICE_DSN or provide an unpooled Neon URL "
                    "with --env-file.\n"
                ),
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": "Invalid PostgreSQL service arguments.\n",
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": "Cannot read the Neon PostgreSQL environment file.\n",
                "stdout": "",
            },
            {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "operation": "verify",\n'
                    '  "writes": false,\n'
                    '  "status": "ready",\n'
                    '  "checks": {\n'
                    '    "relations_present": true,\n'
                    '    "roles_safe": true,\n'
                    '    "migration_history_matches": true,\n'
                    '    "table_contracts_match": true,\n'
                    '    "privileges_match": true\n'
                    "  }\n"
                    "}\n"
                ),
            },
            {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "operation": "apply",\n'
                    '  "writes": false,\n'
                    '  "status": "ready",\n'
                    '  "applied": [],\n'
                    '  "checks": {\n'
                    '    "relations_present": true,\n'
                    '    "roles_safe": true,\n'
                    '    "migration_history_matches": true,\n'
                    '    "table_contracts_match": true,\n'
                    '    "privileges_match": true\n'
                    "  }\n"
                    "}\n"
                ),
            },
        ],
        "connections": [
            [
                "postgresql://example@localhost/example",
                [
                    [
                        "autocommit",
                        False,
                    ],
                    [
                        "connect_timeout",
                        10,
                    ],
                ],
            ],
            [
                "postgresql://example@localhost/example",
                [
                    [
                        "autocommit",
                        False,
                    ],
                    [
                        "connect_timeout",
                        10,
                    ],
                ],
            ],
        ],
        "first_apply_statements": [
            "SET TRANSACTION READ WRITE | null",
            "SET LOCAL search_path = pg_catalog, public | null",
            "SET LOCAL statement_timeout = '30000ms' | null",
            "SET LOCAL lock_timeout = '5000ms' | null",
            "SELECT pg_try_advisory_xact_lock(1685089329, 1) | null",
            "CREATE SCHEMA IF NOT EXISTS dpl_curated; CREATE TABLE IF NOT | null",
            "SELECT version, name, sha256 FROM dpl_curated.schema_migrati | [2]",
            "-- Immutable migration: add a new numbered file for subseque | null",
            (
                "INSERT INTO dpl_curated.schema_migrations (version, name, sh | "
                '[1, "0001_curated_dataset_service.sql", '
                '"b213ecc11c071baaae68a97b4f8da4b2deacfb047af20dcf25364e31f1ae1889"]'
            ),
            (
                "SELECT count(*) FROM unnest(%s::text[]) name WHERE pg_catalo | "
                '[["public.ons_pay_geography_year", '
                '"public.ons_pay_local_authority_yoy", '
                '"dpl_curated.publications", "dpl_curated.schema_migrations"]]'
            ),
            (
                "SELECT rolname FROM pg_catalog.pg_roles r WHERE rolname = AN | "
                '[["dpl_curated_reader", "dpl_curated_writer"]]'
            ),
            "SELECT version, name, sha256 FROM dpl_curated.schema_migrati | [2]",
            (
                "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.attty | "
                '["public.ons_pay_geography_year"]'
            ),
            (
                "SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid | "
                '["public.ons_pay_geography_year"]'
            ),
            (
                "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.attty | "
                '["public.ons_pay_local_authority_yoy"]'
            ),
            (
                "SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid | "
                '["public.ons_pay_local_authority_yoy"]'
            ),
            (
                "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.attty | "
                '["dpl_curated.publications"]'
            ),
            (
                "SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid | "
                '["dpl_curated.publications"]'
            ),
            (
                "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.attty | "
                '["dpl_curated.schema_migrations"]'
            ),
            (
                "SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid | "
                '["dpl_curated.schema_migrations"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_reader', %s, 'SELECT | "
                '["public.ons_pay_geography_year", '
                '"public.ons_pay_geography_year", "public.ons_pay_geography_year"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_reader', %s, 'SELECT | "
                '["public.ons_pay_local_authority_yoy", '
                '"public.ons_pay_local_authority_yoy", '
                '"public.ons_pay_local_authority_yoy"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_reader', %s, 'SELECT | "
                '["dpl_curated.publications", "dpl_curated.publications", '
                '"dpl_curated.publications"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_reader', %s, 'SELECT | "
                '["dpl_curated.schema_migrations", '
                '"dpl_curated.schema_migrations", "dpl_curated.schema_migrations"]'
            ),
            (
                "SELECT has_schema_privilege('dpl_curated_reader', %s, 'USAGE | "
                '["public", "public"]'
            ),
            (
                "SELECT has_schema_privilege('dpl_curated_reader', %s, 'USAGE | "
                '["dpl_curated", "dpl_curated"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["public.ons_pay_geography_year", "SELECT"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["public.ons_pay_geography_year", "INSERT"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["public.ons_pay_geography_year", "UPDATE"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["public.ons_pay_local_authority_yoy", "SELECT"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["public.ons_pay_local_authority_yoy", "INSERT"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["public.ons_pay_local_authority_yoy", "UPDATE"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["dpl_curated.publications", "SELECT"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["dpl_curated.publications", "INSERT"]'
            ),
            (
                "SELECT has_table_privilege('dpl_curated_writer', %s, %s) | "
                '["dpl_curated.schema_migrations", "SELECT"]'
            ),
            "SELECT has_schema_privilege('dpl_curated_writer', 'public',  | null",
            "COMMIT | null",
        ],
        "managed_tables": {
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
        "migrations": [
            [
                1,
                "0001_curated_dataset_service.sql",
                "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20dcf25364e31f1ae1889",
                "5a874c2adc61c1da466ddc018cadd2349577c9644cb08d2fa743862b88010804",
                3841,
            ],
        ],
        "preview": {
            "migrations": [
                {
                    "name": "0001_curated_dataset_service.sql",
                    "sha256": "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20dcf25364e31f1ae1889",
                    "version": 1,
                },
            ],
            "operation": "preview",
            "relations": [
                "public.ons_pay_geography_year",
                "public.ons_pay_local_authority_yoy",
                "dpl_curated.publications",
                "dpl_curated.schema_migrations",
            ],
            "roles": [
                "dpl_curated_reader",
                "dpl_curated_writer",
            ],
            "writes": False,
        },
        "runs": [
            [
                {
                    "checks": {
                        "migration_history_matches": False,
                        "privileges_match": False,
                        "relations_present": False,
                        "roles_safe": True,
                        "table_contracts_match": False,
                    },
                    "operation": "verify",
                    "status": "not_ready",
                    "writes": False,
                },
                7,
                "04dc243a1d3a633db2641bd92885e8a409995919252d031ff2d75277a3257104",
            ],
            [
                {
                    "applied": [
                        1,
                    ],
                    "checks": {
                        "migration_history_matches": True,
                        "privileges_match": True,
                        "relations_present": True,
                        "roles_safe": True,
                        "table_contracts_match": True,
                    },
                    "operation": "apply",
                    "status": "ready",
                    "writes": True,
                },
                37,
                "668299688aafcffe1fcf4aa16efd764fac6f47a39d4bd4c3b27febf6999cb2b6",
            ],
            [
                {
                    "applied": [],
                    "checks": {
                        "migration_history_matches": True,
                        "privileges_match": True,
                        "relations_present": True,
                        "roles_safe": True,
                        "table_contracts_match": True,
                    },
                    "operation": "apply",
                    "status": "ready",
                    "writes": False,
                },
                72,
                "fdf4a459577cd55a55052d2b02d27e78e40c5723cbc050c30c649a03f1e91283",
            ],
            [
                {
                    "checks": {
                        "migration_history_matches": True,
                        "privileges_match": True,
                        "relations_present": True,
                        "roles_safe": True,
                        "table_contracts_match": True,
                    },
                    "operation": "verify",
                    "status": "ready",
                    "writes": False,
                },
                104,
                "9c59c4b3961b999f34c92cfa1d5a83c851b8c49b90faad9af076211b82051087",
            ],
            [
                "PostgresServiceError: Migration history is unknown or has changed.",
                8,
                "e09d184c46a94a2006eeb7d844a03905aaea94801e66695b23549bc8dc5a0c38",
            ],
            [
                {
                    "checks": {
                        "migration_history_matches": False,
                        "privileges_match": True,
                        "relations_present": True,
                        "roles_safe": True,
                        "table_contracts_match": True,
                    },
                    "operation": "verify",
                    "status": "not_ready",
                    "writes": False,
                },
                40,
                "52f91475ede66ffd450ad3ca351d942980d5fded1164f69ba47e9571769d8349",
            ],
            [
                "PostgresServiceError: Another dataset migration is running.",
                6,
                "4e1d15bcab93dae1424c8bb981676dbd4352ba2326f5b53db9b75ba1722b605e",
            ],
            [
                "PostgresServiceError: An idle connection with autocommit=False is required.",
                0,
                "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
            ],
            [
                "PostgresServiceError: An idle connection with autocommit=False is required.",
                0,
                "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
            ],
            [
                "PostgresServiceError: Dataset schema or roles require operator inspection.",
                30,
                "407976e1a4d5c0ca2d755162e97593339e3c2faa6975324c50f6df35e0b3ee68",
            ],
        ],
    },
}


# The pipelines' modules in the lab's roles.


def _load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("registry_ingest_inputs_compatibility", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    modules = SimpleNamespace(
        handoff=registry_handoff,
        fetch=registry_fetch,
        cli=registry_cli,
        guard=run_guard,
        service=postgres_service,
        service_cli=postgres_service_cli,
        inputs=_load_script(),
        LocalBlobStore=LocalBlobStore,
        S3BlobStore=S3BlobStore,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]


def test_the_migration_ledger_row_is_the_lab_s() -> None:
    """The row that PostgreSQL databases already hold: changing it is a change of contract."""
    (migration,) = postgres_service.migrations()
    assert (migration.version, migration.name, migration.sha256) == (
        1,
        "0001_curated_dataset_service.sql",
        "b213ecc11c071baaae68a97b4f8da4b2deacfb047af20dcf25364e31f1ae1889",
    )
