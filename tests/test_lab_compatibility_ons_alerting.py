"""Byte-equality with data-platform-lab for the P6-6 modules: ONS alerting.

Release-health assessments and the content-addressed history records they are archived as, the
trends read back from that history, alert-policy and comparison-gate fingerprints, the history
alerts, their point-in-time replay and the paired comparison of two policies, gate evaluations,
and the JSON, CSV, Prometheus text and refusals of the ``ons-pay-release`` command are read by
the lab's tools, by monitors and by people. None of them may change when the lab starts
importing these modules from here. Every expected value below was computed by running the lab's
own code at ``SOURCE_COMMIT`` (a ``git archive`` export, with DuckDB 2.0.1 and pyarrow 26.0.1, on
Python 3.13), and frozen here. The scenario code is shared: it is the code that ran against the
lab. Clocks, monotonic timers and run identifiers are fixed; the registry sources are Git
commits with a fixed identity and time; and every input is a neutral example. Paths under the
scratch directory are given a neutral name, since they differ per run and per platform. Texts
longer than 4,000 characters (the longer reports, comparisons and Prometheus texts) are frozen
as their SHA-256 and length, which still compares them byte for byte.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterator
from dataclasses import fields, is_dataclass
from datetime import UTC, date, datetime, timedelta, tzinfo
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, NamedTuple, Self

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.ons_pay import catalog, curation, refresh, release_cli, release_store
from data_platform_pipelines.ons_pay.monitoring import (
    alert_comparison,
    alert_comparison_gate,
    alert_policy,
    history_alerts,
    history_replay,
    monitor,
    release_health,
    release_history,
)
from data_platform_pipelines.registry import handoff

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# observability/ons_pay_release_health.py, _release_history, _alert_policy, _history_alerts,
# _history_replay, _alert_comparison and _alert_comparison_gate, and serving/release_cli.py at
# SOURCE_COMMIT. ``scenarios`` takes ``modules``, the modules it drives in the roles the lab's
# play (``curation``, ``catalog``, ``refresh``, ``handoff``, ``monitor`` and ``release_store``,
# which prepare and activate the vintages, and ``release_health``, ``release_history``,
# ``alert_policy``, ``history_alerts``, ``history_replay``, ``alert_comparison``,
# ``alert_comparison_gate`` and ``release_cli``, and the ``LocalBlobStore`` class), and an empty
# scratch directory.

REGISTRY = "DiogoRibeiro7/data"
"""The public registry the ONS modules accept: its name is hashed into curation receipts."""
DATASET = "ons-gross-median-weekly-pay"
SOURCE_PATH = f"datasets/{DATASET}/raw/gross-median-weekly-pay.csv"
COMMIT_TIME = 1767225600
"""2026-01-01T00:00:00Z: the author and committer time of every fixture commit."""
AS_OF = date(2026, 12, 7)
RETRIEVED_AT = "2026-11-26"
START = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
"""The fixed clock's origin; its first reading is one second later."""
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
"""The first vintage: one of seven rows without pay."""
ONE_MORE_MISSING = PAY_CSV.replace("2022-04-01,100,Pounds,£,90,110,,", "2022-04-01,,Pounds,£,,,x,")
TWO_MORE_MISSING = ONE_MORE_MISSING.replace(
    "2022-04-01,200,Pounds,£,,,,", "2022-04-01,,Pounds,£,,,x,"
)
LIMITS = {
    "max_added_rows": 0,
    "max_removed_rows": 0,
    "max_revised_rows": 1,
    "max_newly_missing_pay_rows": 1,
    "max_missing_pay_increase_pp": 15.0,
    "max_absolute_pay_revision_gbp": 0.0,
}
"""The release gate each later activation passes: one more row without pay at a time."""
HEALTH = {"max_source_age_days": 30, "max_missing_pay_percent": 20.0}
"""The health thresholds of the recorded assessments: only the first vintage is healthy."""
EXAMPLE_POLICY = """{
  "schema_version": 1,
  "name": "ons-pay-quality-example",
  "last": 50,
  "max_assessment_age_hours": 36,
  "alert_after_unhealthy": 3,
  "max_unhealthy_share_percent": 50,
  "max_missing_pay_increase_pp": 3,
  "max_cumulative_missing_pay_drift_pp": 8
}
"""
"""The lab's ``configs/ons-pay-alert-policy.example.json``."""
CANDIDATE_POLICY = """{
  "schema_version": 1,
  "name": "ons-pay-quality-sensitive",
  "last": 20,
  "max_assessment_age_hours": 24,
  "alert_after_unhealthy": 2,
  "max_unhealthy_share_percent": 40,
  "max_missing_pay_increase_pp": 2,
  "max_cumulative_missing_pay_drift_pp": 5
}
"""
"""The lab's ``configs/ons-pay-alert-policy.candidate.example.json``."""
EXAMPLE_GATE = """{
  "schema_version": 1,
  "name": "candidate-rollout-review",
  "min_evaluated": 10,
  "max_alert_added": 3,
  "max_became_unavailable": 0,
  "max_alert_to_unavailable": 0,
  "max_status_changed": 5
}
"""
"""The lab's ``configs/ons-pay-alert-comparison-gate.example.json``."""
BAD_POLICIES = {
    "duplicate": '{"schema_version":1,"name":"one","name":"two"}',
    "unknown": '{"schema_version":1,"name":"one","max_missing_rate":3}',
    "no_name": '{"schema_version":1}',
    "no_version": '{"name":"one"}',
    "version_2": '{"schema_version":2,"name":"one"}',
    "version_true": '{"schema_version":true,"name":"one"}',
    "bad_name": '{"schema_version":1,"name":"Bad Name"}',
    "last_true": '{"schema_version":1,"name":"one","last":true}',
    "last_zero": '{"schema_version":1,"name":"one","last":0}',
    "last_1001": '{"schema_version":1,"name":"one","last":1001}',
    "streak_zero": '{"schema_version":1,"name":"one","alert_after_unhealthy":0}',
    "share_101": '{"schema_version":1,"name":"one","max_unhealthy_share_percent":101}',
    "increase_negative": '{"schema_version":1,"name":"one","max_missing_pay_increase_pp":-1}',
    "increase_101": '{"schema_version":1,"name":"one","max_missing_pay_increase_pp":101}',
    "age_text": '{"schema_version":1,"name":"one","max_assessment_age_hours":"4"}',
    "age_true": '{"schema_version":1,"name":"one","max_assessment_age_hours":true}',
    "drift_overflow": (
        '{"schema_version":1,"name":"one","max_cumulative_missing_pay_drift_pp":1e400}'
    ),
    "age_nan": '{"schema_version":1,"name":"one","max_assessment_age_hours":NaN}',
    "age_infinity": '{"schema_version":1,"name":"one","max_assessment_age_hours":Infinity}',
    "array": "[]",
    "not_json": "{bad JSON",
}
BAD_GATES = {
    "duplicate": '{"schema_version":1,"name":"valid","name":"duplicate"}',
    "nan": '{"schema_version":1,"name":"valid","max_alert_added":NaN}',
    "infinity": '{"schema_version":1,"name":"valid","max_alert_added":Infinity}',
    "false_budget": '{"schema_version":1,"name":"valid","max_alert_added":false}',
    "unknown": '{"schema_version":1,"name":"valid","unexpected":5}',
    "no_name": '{"schema_version":1,"max_alert_added":0}',
    "empty_gate": '{"schema_version":1,"name":"valid"}',
    "array": "[1,2,3]",
    "not_json": "{invalid}",
}


LONGEST = 4000


def _digest(data: str | bytes) -> str:
    return hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data).hexdigest()


class _Clock(datetime):
    """Stands in for ``datetime`` in the modules under test: each reading is one second on."""

    ticks = 0

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        _Clock.ticks += 1
        return cls.fromtimestamp(START.timestamp() + _Clock.ticks, UTC)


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
    """Fixed clocks, monotonic timers and run identifiers in every module that reads them."""
    with contextlib.ExitStack() as stack:
        for module in (
            modules.curation,
            modules.refresh,
            modules.handoff,
            modules.monitor,
            modules.release_store,
            modules.release_health,
            modules.release_history,
            modules.history_alerts,
        ):
            stack.enter_context(_patched(module, datetime=_Clock))
        for module in (modules.curation, modules.refresh, modules.handoff):
            stack.enter_context(_patched(module, uuid4=_Ids.uuid4))
        stack.enter_context(_patched(modules.refresh, time=_Ticks))
        yield


_DIRECTORY = -1
"""The descriptor ``_PosixOs.open`` returns for a directory, which only ``fsync`` and ``close``
accept."""


class _PosixOs:
    """The ``os`` module, with the ``O_NOFOLLOW`` and ``O_DIRECTORY`` flags a host without them
    lacks, and a directory that opens, syncs and closes without doing anything."""

    O_NOFOLLOW = 0
    O_DIRECTORY = 0

    def open(self, path: Any, flags: int, *args: Any) -> int:
        return _DIRECTORY if os.path.isdir(path) else os.open(path, flags, *args)

    def fsync(self, descriptor: int) -> None:
        if descriptor != _DIRECTORY:
            os.fsync(descriptor)

    def close(self, descriptor: int) -> None:
        if descriptor != _DIRECTORY:
            os.close(descriptor)

    def __getattr__(self, name: str) -> Any:
        return getattr(os, name)


@contextlib.contextmanager
def _posix(modules: Any) -> Iterator[None]:
    """Stand-ins, on a host without POSIX locks and directory handles, for those the release
    store and the release-health archive take before they write: a lock that always succeeds
    and a directory sync that does nothing. Neither changes what they write or read; on POSIX
    they run as they are."""
    if os.name == "posix":
        yield
        return
    lock = ModuleType("fcntl")
    vars(lock).update(LOCK_EX=2, LOCK_UN=8, flock=lambda descriptor, operation: None)
    saved = sys.modules.get("fcntl")
    sys.modules["fcntl"] = lock
    try:
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                _patched(modules.release_store, os=_PosixOs(), _sync_directory=lambda path: None)
            )
            stack.enter_context(_patched(modules.release_history, os=_PosixOs()))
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
    if isinstance(value, Path):
        return value.as_posix()
    if value is None or isinstance(value, bool | int | float | str):
        return value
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


def _failure(error: Exception) -> str:
    """The class and message of ``error``, followed by those of each cause the modules under
    test raised themselves."""
    text = f"{type(error).__name__}: {error}"
    cause = error.__cause__
    while cause is not None and type(cause).__module__.startswith("data_platform_"):
        text += f" <- {type(cause).__name__}: {cause}"
        cause = cause.__cause__
    return text


def _rendered(function: Callable[[], Any], render: Callable[[Any], Any], neutral: _Neutral) -> Any:
    """``render`` of what ``function()`` returned, or the failure it raised."""
    try:
        value = function()
    except Exception as error:
        return neutral.text(_failure(error))
    return render(value)


def _outcome(function: Callable[[], Any], neutral: _Neutral | None = None) -> Any:
    """What ``function()`` returned, as JSON holds it, or the failure it raised."""
    try:
        return _plain(function())
    except Exception as error:
        return neutral.text(_failure(error)) if neutral is not None else _failure(error)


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


def _json(report: Any, neutral: _Neutral) -> str:
    """A report's dictionary as compact JSON (the command's own output is taken as it prints it)."""
    return neutral.text(json.dumps(report.to_dict(), separators=(",", ":")))


def _held(value: Any) -> Any:
    """``value`` with each text longer than ``LONGEST`` characters held as its SHA-256 and length,
    so that a long report or output is still compared byte for byte but not written out here."""
    if isinstance(value, dict):
        return {key: _held(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_held(item) for item in value]
    if isinstance(value, str) and len(value) > LONGEST:
        return {"sha256": _digest(value), "characters": len(value)}
    return value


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


def _source(scratch: Path, name: str, csv_text: str) -> _Source:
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
            "retrieved_at": RETRIEVED_AT,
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
    return _Source(path, root)


def _vintages(modules: Any, scratch: Path) -> tuple[Path, tuple[Any, ...]]:
    """Refresh three vintages, each with one more row without pay than the one before, into
    ``scratch/data``; return that root and the vintages' keys."""
    sources = [
        _source(scratch, name, text)
        for name, text in (
            ("first", PAY_CSV),
            ("second", ONE_MORE_MISSING),
            ("third", TWO_MORE_MISSING),
        )
    ]
    data = scratch / "data"
    result = modules.refresh.refresh_ons_pay(
        sources=[modules.refresh.RefreshSource(item.manifest, item.root) for item in sources],
        store=modules.LocalBlobStore(scratch / "objects"),
        output_root=data,
        as_of=AS_OF,
    )
    key = modules.catalog.VintageKey
    return data, tuple(key(1, item.registry_commit, item.source_sha256) for item in result.sources)


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text.encode("utf-8"))
    return path


def _records(data: Path) -> dict[str, str]:
    """Each archived assessment's file name and the SHA-256 of its bytes."""
    directory = data / "releases" / "ons-pay" / "health" / "assessments"
    paths = sorted(directory.iterdir()) if directory.is_dir() else []
    return {path.name: _digest(path.read_bytes()) for path in paths}


def policy_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Alert policies and comparison gates: defaults, files, overrides, fingerprints and every
    refusal, with no release and no archive."""
    policies, gates = modules.alert_policy, modules.alert_comparison_gate
    neutral = _Neutral(scratch)

    def described(value: Any) -> dict[str, Any]:
        return {"value": value.to_dict(), "sha256": value.sha256}

    def attempt(function: Callable[[], Any]) -> Any:
        return _rendered(function, described, neutral)

    results: dict[str, Any] = {"default_policy": described(policies.AlertPolicy())}
    results["policy_files"] = {
        name: attempt(partial(policies.load_alert_policy, _write(scratch / f"{name}.json", text)))
        for name, text in (
            ("example", EXAMPLE_POLICY),
            ("candidate", CANDIDATE_POLICY),
            (
                "example_compact_reordered",
                json.dumps(json.loads(EXAMPLE_POLICY), sort_keys=True, separators=(",", ":")),
            ),
            ("minimal", '{"name":"minimal","schema_version":1}'),
        )
    }
    results["bad_policy_files"] = {
        name: _outcome(
            partial(policies.load_alert_policy, _write(scratch / "bad" / f"{name}.json", text)),
            neutral,
        )
        for name, text in BAD_POLICIES.items()
    }
    oversized = scratch / "oversized.json"
    oversized.write_bytes(b'{"schema_version":1,"name":"big","x":"' + b"a" * 70_000 + b'"}')
    latin = scratch / "latin-1.json"
    latin.write_bytes('{"schema_version":1,"name":"café"}'.encode("latin-1"))
    results["unreadable_policy_files"] = {
        name: _outcome(partial(policies.load_alert_policy, path), neutral)
        for name, path in (
            ("oversized", oversized),
            ("latin_1", latin),
            ("missing", scratch / "missing.json"),
            ("directory", scratch),
        )
    }
    example = policies.load_alert_policy(scratch / "example.json")
    results["overrides"] = {
        name: attempt(partial(example.with_overrides, **changes))
        for name, changes in (
            ("none", {}),
            ("last", {"last": 7}),
            (
                "every",
                {
                    "last": 3,
                    "max_assessment_age_hours": 0.5,
                    "alert_after_unhealthy": 1,
                    "max_unhealthy_share_percent": 100,
                    "max_missing_pay_increase_pp": 0,
                    "max_cumulative_missing_pay_drift_pp": 0.25,
                },
            ),
            ("last_zero", {"last": 0}),
            ("share_above_100", {"max_unhealthy_share_percent": 100.5}),
            ("negative_age", {"max_assessment_age_hours": -1}),
            ("streak_false", {"alert_after_unhealthy": False}),
            ("nan_drift", {"max_cumulative_missing_pay_drift_pp": float("nan")}),
        )
    }
    results["constructed_policies"] = {
        name: attempt(partial(policies.AlertPolicy, **arguments))
        for name, arguments in (
            ("named", {"name": "a-b-1"}),
            ("float_last", {"last": 2.0}),
            ("name_too_long", {"name": "a" * 65}),
            ("name_digit_first", {"name": "1abc"}),
            ("version_float", {"schema_version": 1.0}),
        )
    }

    results["gate_files"] = {
        name: attempt(
            partial(gates.load_alert_comparison_gate, _write(scratch / f"gate-{name}.json", text))
        )
        for name, text in (
            ("example", EXAMPLE_GATE),
            (
                "example_compact_reordered",
                json.dumps(json.loads(EXAMPLE_GATE), sort_keys=True, separators=(",", ":")),
            ),
            ("evaluated_only", '{"schema_version":1,"name":"evidence","min_evaluated":2}'),
            ("budget_only", '{"schema_version":1,"name":"budget","max_status_changed":0}'),
        )
    }
    results["bad_gate_files"] = {
        name: _outcome(
            partial(
                gates.load_alert_comparison_gate,
                _write(scratch / "bad-gates" / f"{name}.json", text),
            ),
            neutral,
        )
        for name, text in BAD_GATES.items()
    }
    results["unreadable_gate_files"] = {
        name: _outcome(partial(gates.load_alert_comparison_gate, path), neutral)
        for name, path in (
            ("oversized", oversized),
            ("latin_1", latin),
            ("missing", scratch / "missing-gate.json"),
        )
    }
    valid = {
        "name": "review-rules",
        "min_evaluated": 4,
        "max_alert_added": 3,
        "max_became_unavailable": 0,
        "max_alert_to_unavailable": 0,
        "max_status_changed": 3,
    }
    results["constructed_gates"] = {
        name: attempt(partial(gates.AlertComparisonGate, **arguments))
        for name, arguments in (
            ("default", {}),
            ("review_rules", valid),
            ("version_true", valid | {"schema_version": True}),
            ("version_2", valid | {"schema_version": 2}),
            ("upper_name", valid | {"name": "UpperCase"}),
            ("empty_name", valid | {"name": ""}),
            ("evaluated_true", valid | {"min_evaluated": True}),
            ("evaluated_zero", valid | {"min_evaluated": 0}),
            ("evaluated_1001", valid | {"min_evaluated": 1001}),
            ("added_true", valid | {"max_alert_added": True}),
            ("added_negative", valid | {"max_alert_added": -1}),
            ("unavailable_1001", valid | {"max_became_unavailable": 1001}),
            ("to_unavailable_float", valid | {"max_alert_to_unavailable": 1.5}),
            ("changed_text", valid | {"max_status_changed": "3"}),
        )
    }
    return results


def _record(modules: Any, data: Path, **thresholds: Any) -> dict[str, Any]:
    """Assess the active release with ``HEALTH`` (or ``thresholds``) and archive the report;
    return its JSON, its Prometheus text and the record's SHA-256."""
    neutral = _Neutral(data)
    report = modules.release_health.assess_ons_pay_release(data_root=data, **(thresholds or HEALTH))
    sha = modules.release_history.ReleaseHealthArchive(data).record(report)
    return {
        "json": _json(report, neutral),
        "prometheus": modules.release_health.format_release_prometheus(report),
        "record_sha256": sha,
    }


def _history(modules: Any, scratch: Path) -> tuple[Path, tuple[Any, ...], dict[str, Any]]:
    """Activate the three vintages in turn, roll back to the first, activate the second and the
    third again, and archive an assessment of every generation, two of the last; return the data
    root, the vintages' keys and what each step returned."""
    data, keys = _vintages(modules, scratch)
    store = modules.release_store.ReleaseStore(data)
    steps: dict[str, Any] = {
        "no_release": _outcome(
            partial(modules.release_health.assess_ons_pay_release, data_root=data, **HEALTH)
        ),
        "empty_trends": _json(
            modules.release_history.ReleaseHealthArchive(data).trends(), _Neutral(scratch)
        ),
    }
    store.activate(candidate=keys[0], expected_generation=0, bootstrap=True, reason="Start")
    steps["generation_1"] = _record(modules, data)
    for generation, key in ((1, keys[1]), (2, keys[2])):
        store.activate(
            candidate=key, expected_generation=generation, reason="Reviewed source", **LIMITS
        )
        steps[f"generation_{generation + 1}"] = _record(modules, data)
    store.rollback(to_generation=1, expected_generation=3, reason="Restart from the first")
    steps["generation_4"] = _record(modules, data)
    store.activate(candidate=keys[1], expected_generation=4, reason="Promote second", **LIMITS)
    steps["generation_5"] = _record(modules, data)
    store.activate(candidate=keys[2], expected_generation=5, reason="Promote third", **LIMITS)
    steps["generation_6"] = _record(modules, data)
    steps["generation_6_again"] = _record(modules, data)
    steps["records"] = _records(data)
    return data, keys, steps


def health_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Assessments under other thresholds, which are not recorded: no thresholds, a breached
    refresh age, a breached source age, a corrupt active table, and the refusals."""
    neutral = _Neutral(scratch)
    data, keys = _vintages(modules, scratch)
    store = modules.release_store.ReleaseStore(data)
    assess = partial(modules.release_health.assess_ons_pay_release, data_root=data)
    store.activate(candidate=keys[0], expected_generation=0, bootstrap=True, reason="Start")
    store.activate(candidate=keys[1], expected_generation=1, reason="Reviewed source", **LIMITS)

    def assessed(**thresholds: Any) -> Any:
        return _rendered(
            partial(assess, **thresholds),
            lambda report: {
                "json": _json(report, neutral),
                "prometheus": modules.release_health.format_release_prometheus(report),
            },
            neutral,
        )

    results: dict[str, Any] = {
        "no_thresholds": assessed(),
        "missing_pay_only": assessed(max_missing_pay_percent=20.0),
        "refresh_age": assessed(max_missing_pay_percent=20.0, max_refresh_age_hours=0.0),
        "source_age": assessed(max_source_age_days=5, max_missing_pay_percent=20.0),
        "strict_missing_pay": assessed(max_missing_pay_percent=10.0),
        "naive_reference": assessed(now=datetime(2026, 12, 7, 12, 30)),
        "invalid_threshold": assessed(max_missing_pay_percent=101.0),
        "fractional_source_age": assessed(max_source_age_days=1.5),
    }
    archive = modules.release_history.ReleaseHealthArchive(data)
    stale = assess(**HEALTH)
    store.activate(candidate=keys[2], expected_generation=2, reason="Reviewed source", **LIMITS)
    results["stale_record"] = _outcome(partial(archive.record, stale), neutral)
    results["records_after_stale"] = _records(data)
    pins = f"{keys[2].registry_commit}/{keys[2].source_sha256}"
    table = sorted(data.glob(f"*/{DATASET}/v1/{pins}/*.parquet"))[0]
    table.write_bytes(table.read_bytes() + b"\0")
    results["corrupt_active_table"] = assessed(**HEALTH)
    return results


def history_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The archived assessments, the trends read back from them, and the refusals of a
    damaged archive."""
    neutral = _Neutral(scratch)
    data, _, steps = _history(modules, scratch)
    archive = modules.release_history.ReleaseHealthArchive(data)

    def trends(**options: Any) -> Any:
        return _rendered(
            partial(archive.trends, **options),
            lambda report: {
                "json": _json(report, neutral),
                "csv": modules.release_history.format_trends_csv(report),
            },
            neutral,
        )

    results: dict[str, Any] = {"steps": steps}
    results["trends"] = {
        "default": trends(),
        "last_3": trends(last=3),
        "generation_6": trends(generation=6),
        "generation_6_last_1": trends(last=1, generation=6),
        "generation_7": trends(generation=7),
        "everything": trends(last=None),
        "last_zero": trends(last=0),
        "last_1001": trends(last=1001),
        "last_true": trends(last=True),
        "generation_zero": trends(generation=0),
    }
    damaged: dict[str, Any] = {}
    records = data / "releases" / "ons-pay" / "health" / "assessments"
    first = sorted(records.iterdir())[0]
    original = first.read_bytes()

    def damage(name: str, change: Callable[[], Any], restore: Callable[[], Any]) -> None:
        change()
        damaged[name] = trends(last=1)
        restore()

    restore = partial(first.write_bytes, original)
    damage(
        "tampered_record",
        partial(first.write_bytes, original.replace(b'"keep"', b'"kept"', 1)),
        restore,
    )
    damage("noncanonical_record", partial(first.write_bytes, original + b"\n"), restore)
    renamed = records / ("0" * 64 + ".json")
    damage("renamed_record", partial(renamed.write_bytes, original), renamed.unlink)
    stray = records / "notes.json"
    damage("stray_file", partial(stray.write_bytes, original), stray.unlink)

    def forge(name: str, envelope: dict[str, Any]) -> None:
        """Damage the archive with ``envelope``, canonical and named by its SHA-256."""
        text = json.dumps(envelope, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        payload = (text + "\n").encode("utf-8")
        path = records / f"{_digest(payload)}.json"
        damage(name, partial(path.write_bytes, payload), path.unlink)

    monitor_changes: dict[str, dict[str, Any]] = {
        "future_dated": {"checked_at_utc": "2027-01-01T00:00:00+00:00"},
        "not_utc": {"checked_at_utc": "2026-12-07T13:00:00+01:00"},
        "unknown_status": {"status": "degraded"},
        "bad_run_id": {"latest_batch_run_id": "run-1"},
    }
    for name, change in monitor_changes.items():
        envelope = json.loads(original)
        envelope["report"]["active_monitor"].update(change)
        forge(name, envelope)
    envelope_changes: dict[str, dict[str, Any]] = {
        "unknown_schema": {"schema_version": 2},
        "unknown_pipeline": {"pipeline_name": "ons_pay_monitor"},
    }
    for name, change in envelope_changes.items():
        forge(name, json.loads(original) | change)
    head = data / "releases" / "ons-pay" / "active.json"
    damage("missing_release_head", head.unlink, partial(head.write_bytes, head.read_bytes()))
    shutil.move(str(records), str(records.with_name("moved")))
    records.write_bytes(b"")
    damaged["archive_is_a_file"] = trends()
    damaged["record_into_a_file"] = _outcome(
        lambda: archive.record(
            modules.release_health.assess_ons_pay_release(data_root=data, **HEALTH)
        ),
        neutral,
    )
    records.unlink()
    shutil.move(str(records.with_name("moved")), str(records))
    damaged["restored"] = trends(last=1)
    results["damaged"] = damaged
    results["records"] = _records(data)
    return results


def alert_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """History alerts on the archive: default, example and candidate policies, explicit
    overrides and reference times, their Prometheus text, and the refusals."""
    neutral = _Neutral(scratch)
    data, _, steps = _history(modules, scratch)
    policies = modules.alert_policy
    example = policies.load_alert_policy(_write(scratch / "example.json", EXAMPLE_POLICY))
    candidate = policies.load_alert_policy(_write(scratch / "candidate.json", CANDIDATE_POLICY))
    evaluate = partial(modules.history_alerts.evaluate_ons_pay_history_alerts, data_root=data)
    latest = json.loads(steps["generation_6_again"]["json"])["active_monitor"]["checked_at_utc"]
    first = json.loads(steps["generation_1"]["json"])["active_monitor"]["checked_at_utc"]
    later = datetime.fromisoformat(latest)

    def alerts(function: Callable[..., Any] = evaluate, **options: Any) -> Any:
        return _rendered(
            partial(function, **options),
            lambda report: {
                "json": _json(report, neutral),
                "prometheus": modules.history_alerts.format_history_alerts_prometheus(report),
            },
            neutral,
        )

    results: dict[str, Any] = {
        "default": alerts(),
        "example": alerts(policy=example),
        "candidate": alerts(policy=candidate),
        "example_36_hours_later": alerts(policy=example, now=later + timedelta(hours=36)),
        "example_37_hours_later": alerts(policy=example, now=later + timedelta(hours=37)),
        "example_in_another_zone": alerts(
            policy=example,
            now=(later + timedelta(hours=1)).astimezone(
                datetime.fromisoformat("2026-12-07T00:00:00-05:00").tzinfo
            ),
        ),
        "before_the_latest": alerts(policy=example, now=datetime.fromisoformat(first)),
        "overrides": alerts(
            policy=example,
            last=2,
            alert_after_unhealthy=1,
            max_unhealthy_share_percent=0,
            max_missing_pay_increase_pp=20,
            max_cumulative_missing_pay_drift_pp=100,
            max_assessment_age_hours=1,
        ),
        "last_one": alerts(policy=candidate, last=1),
        "naive_reference": alerts(policy=example, now=datetime(2026, 12, 8, 12, 0)),
        "invalid_override": alerts(policy=example, last=0),
        "invalid_share": alerts(max_unhealthy_share_percent=150),
    }
    empty = scratch / "empty"
    empty.mkdir()
    results["no_release"] = alerts(
        partial(modules.history_alerts.evaluate_ons_pay_history_alerts, data_root=empty),
        policy=example,
    )
    unrecorded = scratch / "unrecorded"
    shutil.copytree(data, unrecorded)
    shutil.rmtree(unrecorded / "releases" / "ons-pay" / "health")
    results["no_records"] = alerts(
        partial(modules.history_alerts.evaluate_ons_pay_history_alerts, data_root=unrecorded),
        policy=example,
    )
    store = modules.release_store.ReleaseStore(data)
    store.rollback(to_generation=4, expected_generation=6, reason="Return to the first")
    results["after_unrecorded_rollback"] = alerts(policy=example)
    results["after_recorded_rollback"] = _record(modules, data)
    results["after_recorded_rollback_alerts"] = alerts(policy=example)
    return results


def replay_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Point-in-time replay of the default, example and candidate policies, short windows and
    output limits, and the refusals."""
    neutral = _Neutral(scratch)
    data, _, _ = _history(modules, scratch)
    policies = modules.alert_policy
    example = policies.load_alert_policy(_write(scratch / "example.json", EXAMPLE_POLICY))
    candidate = policies.load_alert_policy(_write(scratch / "candidate.json", CANDIDATE_POLICY))
    replay = partial(modules.history_replay.replay_ons_pay_history_alerts, data_root=data)

    def replayed(function: Callable[..., Any] = replay, **options: Any) -> Any:
        return _rendered(
            partial(function, **options),
            lambda report: {
                "json": _json(report, neutral),
                "csv": modules.history_replay.format_history_replay_csv(report),
            },
            neutral,
        )

    results: dict[str, Any] = {
        "default": replayed(),
        "example": replayed(policy=example),
        "candidate": replayed(policy=candidate),
        "example_last_3": replayed(policy=example, replay_last=3),
        "candidate_window_2": replayed(policy=candidate.with_overrides(last=2)),
        "replay_last_zero": replayed(policy=example, replay_last=0),
        "replay_last_1001": replayed(policy=example, replay_last=1001),
        "replay_last_true": replayed(policy=example, replay_last=True),
        "replay_last_float": replayed(policy=example, replay_last=1.5),
    }
    empty = scratch / "empty"
    empty.mkdir()
    results["no_release"] = replayed(
        partial(modules.history_replay.replay_ons_pay_history_alerts, data_root=empty)
    )
    return results


def comparison_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Paired comparisons of two policies on the archive, their CSV, gate evaluations that pass
    and fail, and the refusals."""
    neutral = _Neutral(scratch)
    data, _, _ = _history(modules, scratch)
    policies, gates = modules.alert_policy, modules.alert_comparison_gate
    example = policies.load_alert_policy(_write(scratch / "example.json", EXAMPLE_POLICY))
    candidate = policies.load_alert_policy(_write(scratch / "candidate.json", CANDIDATE_POLICY))
    baseline = policies.AlertPolicy(
        name="comparison-baseline",
        alert_after_unhealthy=3,
        max_missing_pay_increase_pp=20,
        max_cumulative_missing_pay_drift_pp=50,
    )
    sensitive = policies.AlertPolicy(
        name="comparison-candidate",
        alert_after_unhealthy=2,
        max_unhealthy_share_percent=80,
        max_missing_pay_increase_pp=10,
        max_cumulative_missing_pay_drift_pp=25,
    )
    compare = partial(modules.alert_comparison.compare_ons_pay_alert_policies, data_root=data)
    review = gates.AlertComparisonGate(
        name="review-rules",
        min_evaluated=4,
        max_alert_added=3,
        max_became_unavailable=0,
        max_alert_to_unavailable=0,
        max_status_changed=3,
    )
    example_gate = gates.load_alert_comparison_gate(_write(scratch / "gate.json", EXAMPLE_GATE))
    gate_set = {
        "example": example_gate,
        "review_rules": review,
        "no_added_alerts": gates.AlertComparisonGate(name="no-added-alerts", max_alert_added=0),
        "evidence_only": gates.AlertComparisonGate(name="evidence-only", min_evaluated=8),
    }

    def compared(function: Callable[..., Any] = compare, **options: Any) -> Any:
        return _rendered(
            partial(function, **options),
            lambda report: {
                "json": _json(report, neutral),
                "csv": modules.alert_comparison.format_alert_policy_comparison_csv(report),
                "gates": {
                    name: _json(
                        gates.evaluate_alert_comparison_gate(report=report, gate=gate), neutral
                    )
                    for name, gate in gate_set.items()
                },
            },
            neutral,
        )

    results: dict[str, Any] = {
        "example_candidate": compared(baseline=example, candidate=candidate),
        "baseline_sensitive": compared(baseline=baseline, candidate=sensitive),
        "identical": compared(baseline=example, candidate=example),
        "reversed_last_4": compared(baseline=sensitive, candidate=baseline, replay_last=4),
        "default_window_1": compared(
            baseline=policies.AlertPolicy(), candidate=sensitive.with_overrides(last=1)
        ),
        "replay_last_zero": compared(baseline=example, candidate=candidate, replay_last=0),
        "replay_last_true": compared(baseline=example, candidate=candidate, replay_last=True),
    }
    empty = scratch / "empty"
    empty.mkdir()
    results["no_release"] = compared(
        partial(modules.alert_comparison.compare_ons_pay_alert_policies, data_root=empty),
        baseline=example,
        candidate=candidate,
    )
    return results


def cli_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Every action of ``ons-pay-release``: JSON, CSV and Prometheus output, the textfile
    export, the explicit record, release decisions, exit codes and refusals."""
    neutral = _Neutral(scratch)
    data, keys = _vintages(modules, scratch)
    policy = _write(scratch / "configs" / "example.json", EXAMPLE_POLICY)
    candidate = _write(scratch / "configs" / "candidate.json", CANDIDATE_POLICY)
    gate = _write(scratch / "configs" / "gate.json", EXAMPLE_GATE)
    loose_gate = _write(
        scratch / "configs" / "loose-gate.json",
        '{"schema_version":1,"name":"loose","min_evaluated":2,"max_status_changed":1000}',
    )
    bad_policy = _write(scratch / "configs" / "bad.json", BAD_POLICIES["unknown"])
    bad_gate = _write(scratch / "configs" / "bad-gate.json", BAD_GATES["empty_gate"])
    metrics = scratch / "metrics"
    metrics.mkdir()

    def run(*arguments: str, root: Path = data) -> dict[str, Any]:
        argv = ["--data-root", str(root), *arguments]
        return _captured(partial(modules.release_cli.main, argv), neutral)

    def textfile(name: str) -> str:
        return (metrics / name).read_text(encoding="utf-8")

    def candidate_pins(key: Any) -> list[str]:
        return [
            "--candidate-registry-commit",
            key.registry_commit,
            "--candidate-source-sha256",
            key.source_sha256,
        ]

    limits = [
        "--max-added-rows",
        "0",
        "--max-removed-rows",
        "0",
        "--max-revised-rows",
        "1",
        "--max-newly-missing-pay-rows",
        "1",
        "--max-missing-pay-increase-pp",
        "15",
        "--max-absolute-pay-revision-gbp",
        "0",
    ]
    health = ["--max-source-age-days", "30", "--max-missing-pay-percent", "20"]
    results: dict[str, Any] = {}
    results["before_release"] = {
        "status": run("status"),
        "assess": run("assess", *health),
        "trends": run("trends"),
        "alerts": run("alerts", "--policy-file", str(policy)),
        "alerts_prometheus": run("alerts", "--format", "prometheus"),
        "replay": run("replay-alerts", "--policy-file", str(policy)),
        "compare": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(policy),
            "--candidate-policy-file",
            str(candidate),
        ),
        "rollback_preview": run(
            "rollback", "--to-generation", "1", "--expected-generation", "0", "--reason", "No"
        ),
    }
    activation = ["activate", *candidate_pins(keys[0]), "--expected-generation", "0"]
    results["bootstrap"] = {
        "preview_without_bootstrap": run(*activation, "--reason", "Start"),
        "preview": run(*activation, "--reason", "Start", "--bootstrap"),
        "apply": run(*activation, "--reason", "Start", "--bootstrap", "--apply"),
        "status": run("status"),
        "assess": run("assess", *health),
        "assess_recorded": run("assess", *health, "--record"),
        "assess_recorded_again": run("assess", *health, "--record", "--format", "prometheus"),
    }
    second = ["activate", *candidate_pins(keys[1]), "--expected-generation", "1"]
    results["second"] = {
        "preview_strict": run(*second, "--reason", "Refresh", "--max-newly-missing-pay-rows", "0"),
        "preview_without_limits": run(*second, "--reason", "Refresh"),
        "stale_generation": run(
            "activate",
            *candidate_pins(keys[1]),
            "--expected-generation",
            "0",
            "--reason",
            "Old",
            *limits,
            "--apply",
        ),
        "apply": run(*second, "--reason", "Refresh", *limits, "--apply"),
        "assess_recorded": run("assess", *health, "--record"),
        "assess_textfile": run(
            "assess", *health, "--format", "prometheus", "--textfile", str(metrics / "assess.prom")
        ),
        "assess_textfile_content": textfile("assess.prom"),
    }
    third = ["activate", *candidate_pins(keys[2]), "--expected-generation", "2"]
    results["third"] = {
        "apply": run(*third, "--reason", "Refresh", *limits, "--apply"),
        "assess_recorded": run("assess", *health, "--record"),
        "assess_recorded_again": run("assess", *health, "--record"),
        "rollback_preview": run(
            "rollback", "--to-generation", "1", "--expected-generation", "3", "--reason", "Back"
        ),
        "rollback_to_current": run(
            "rollback", "--to-generation", "3", "--expected-generation", "3", "--reason", "Same"
        ),
        "rollback_apply": run(
            "rollback",
            "--to-generation",
            "1",
            "--expected-generation",
            "3",
            "--reason",
            "Back",
            "--apply",
        ),
        "assess_after_rollback_recorded": run("assess", *health, "--record"),
        "status": run("status"),
    }
    results["reads"] = {
        "trends": run("trends"),
        "trends_csv": run("trends", "--format", "csv"),
        "trends_generation_3": run("trends", "--generation", "3", "--last", "1"),
        "alerts_default": run("alerts"),
        "alerts_policy": run("alerts", "--policy-file", str(policy)),
        "alerts_overrides": run(
            "alerts",
            "--policy-file",
            str(policy),
            "--last",
            "3",
            "--alert-after-unhealthy",
            "1",
            "--max-unhealthy-share-percent",
            "100",
            "--max-missing-pay-increase-pp",
            "50",
            "--max-cumulative-missing-pay-drift-pp",
            "50",
            "--max-assessment-age-hours",
            "1",
        ),
        "alerts_prometheus": run("alerts", "--policy-file", str(policy), "--format", "prometheus"),
        "alerts_textfile": run(
            "alerts",
            "--policy-file",
            str(candidate),
            "--format",
            "prometheus",
            "--textfile",
            str(metrics / "alerts.prom"),
        ),
        "alerts_textfile_content": textfile("alerts.prom"),
        "replay": run("replay-alerts", "--policy-file", str(policy)),
        "replay_csv": run(
            "replay-alerts",
            "--policy-file",
            str(candidate),
            "--replay-last",
            "3",
            "--format",
            "csv",
        ),
        "replay_overrides": run(
            "replay-alerts",
            "--last",
            "2",
            "--alert-after-unhealthy",
            "1",
            "--max-missing-pay-increase-pp",
            "10",
        ),
        "compare": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(policy),
            "--candidate-policy-file",
            str(candidate),
        ),
        "compare_gate": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(policy),
            "--candidate-policy-file",
            str(candidate),
            "--gate-file",
            str(gate),
        ),
        "compare_loose_gate": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(policy),
            "--candidate-policy-file",
            str(candidate),
            "--gate-file",
            str(loose_gate),
            "--replay-last",
            "3",
        ),
        "compare_csv": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(candidate),
            "--candidate-policy-file",
            str(policy),
            "--format",
            "csv",
        ),
        "validate_policy": run("validate-alert-policy", "--policy-file", str(policy)),
        "validate_gate": run("validate-alert-comparison-gate", "--gate-file", str(gate)),
    }
    missing = scratch / "configs" / "missing.json"
    results["refusals"] = {
        "assess_textfile_json": run("assess", "--textfile", str(metrics / "x.prom")),
        "alerts_textfile_json": run("alerts", "--textfile", str(metrics / "x.prom")),
        "assess_textfile_suffix": run(
            "assess", "--format", "prometheus", "--textfile", str(metrics / "x.txt")
        ),
        "alerts_textfile_missing_parent": run(
            "alerts", "--format", "prometheus", "--textfile", str(metrics / "no" / "x.prom")
        ),
        "assess_threshold": run("assess", "--max-missing-pay-percent", "101"),
        "trends_last": run("trends", "--last", "0"),
        "trends_generation": run("trends", "--generation", "0"),
        "alerts_bad_policy": run("alerts", "--policy-file", str(bad_policy)),
        "alerts_missing_policy": run("alerts", "--policy-file", str(missing)),
        "alerts_bad_override": run("alerts", "--last", "0"),
        "replay_bad_limit": run("replay-alerts", "--replay-last", "0"),
        "replay_bad_override": run("replay-alerts", "--max-unhealthy-share-percent", "101"),
        "compare_bad_gate": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(policy),
            "--candidate-policy-file",
            str(candidate),
            "--gate-file",
            str(bad_gate),
        ),
        "compare_bad_limit": run(
            "compare-alert-policies",
            "--baseline-policy-file",
            str(policy),
            "--candidate-policy-file",
            str(candidate),
            "--replay-last",
            "1001",
        ),
        "validate_bad_policy": run("validate-alert-policy", "--policy-file", str(bad_policy)),
        "validate_missing_policy": run("validate-alert-policy", "--policy-file", str(missing)),
        "validate_bad_gate": run("validate-alert-comparison-gate", "--gate-file", str(bad_gate)),
        # A blank reason is refused when the decision is applied, not in a preview.
        "preview_blank_reason": run(
            "activate",
            *candidate_pins(keys[1]),
            "--expected-generation",
            "4",
            "--reason",
            " ",
            *limits,
        ),
        "apply_blank_reason": run(
            "activate",
            *candidate_pins(keys[1]),
            "--expected-generation",
            "4",
            "--reason",
            " ",
            *limits,
            "--apply",
        ),
        "activate_unknown_vintage": run(
            "activate",
            "--candidate-registry-commit",
            "0" * 40,
            "--candidate-source-sha256",
            "0" * 64,
            "--expected-generation",
            "4",
            "--reason",
            "Unknown",
            *limits,
        ),
        "rollback_unknown_generation": run(
            "rollback", "--to-generation", "9", "--expected-generation", "4", "--reason", "No"
        ),
        "validate_without_release": run(
            "validate-alert-policy", "--policy-file", str(policy), root=scratch / "absent"
        ),
    }
    results["records"] = _records(data)
    results["metrics_files"] = sorted(path.name for path in metrics.iterdir())
    return results


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own empty directory under ``scratch``, with the fixed
    clocks and identifiers started afresh."""
    results: dict[str, Any] = {}
    with _fixed(modules), _posix(modules):
        for name, scenario in (
            ("policy", policy_scenarios),
            ("health", health_scenarios),
            ("history", history_scenarios),
            ("alerts", alert_scenarios),
            ("replay", replay_scenarios),
            ("comparison", comparison_scenarios),
            ("cli", cli_scenarios),
        ):
            directory = scratch / name
            directory.mkdir()
            _Clock.ticks = _Ids.calls = 0
            results[name] = _held(scenario(modules, directory))
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "alerts": {
        "after_recorded_rollback": {
            "json": (
                '{"generation":7,"event_sha256":"dc7031e0190508821d912748f6cff202'
                '61c6f625ae27d16ebc57f0b151014c5f","vintage":{"model_version":1,"'
                'registry_commit":"38c66b4c32273b1e31bde099df5ed828085b084e","sou'
                'rce_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9'
                'fc5523057a879"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:01:55+00:00","vintage":{"model_version":1,"registry_commit":"3'
                '8c66b4c32273b1e31bde099df5ed828085b084e","source_sha256":"e35cd1'
                '9acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"},"st'
                'atus":"healthy","checks":[{"name":"curation_integrity","state":"'
                'pass","observed":1,"threshold":1,"detail":"Pinned '
                'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                'and lineage checks passed"},{"name":"source_freshness","state":"'
                'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                'age within SLA"},{"name":"missing_pay_rate","state":"pass","obse'
                'rved":14.285714285714286,"threshold":20.0,"detail":"Missing pay '
                'share within SLA"},{"name":"refresh_audit_integrity","state":"pa'
                'ss","observed":1,"threshold":null,"detail":"Refresh audit log '
                "passed schema/identity "
                'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                'hold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                'ipped","observed":0.028055555555555556,"threshold":null,"detail"'
                ':"No refresh-age SLA '
                'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":1,"m'
                'issing_pay_percent":14.285714285714286,"geography_year_rows":5,"'
                'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                'tch_success":1,"last_vintage_refresh_age_hours":0.02805555555555'
                '5556},"latest_batch_run_id":"00000000000000000000000000000001","'
                'latest_vintage_success_run_id":"00000000000000000000000000000001'
                '"},"failed_checks":[],"advice":{"action":"keep","reason":"Active'
                " release passes every configured "
                'check.","to_generation":null,"target":null,"reviewed_candidates":[]}}'
            ),
            "prometheus": {
                "characters": 6091,
                "sha256": "86d4fcdcf41de085b5ba54877b1e86edad194ce05ef12b68645a87bc5e439015",
            },
            "record_sha256": "3b98348df3266fe4793db0d7051ea010717a0ca70b4b67baf540ba543782b79e",
        },
        "after_recorded_rollback_alerts": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:01:57+00:00","status":"alert","'
                'active_generation":7,"active_event_sha256":"dc7031e0190508821d91'
                '2748f6cff20261c6f625ae27d16ebc57f0b151014c5f","active_vintage":{'
                '"model_version":1,"registry_commit":"38c66b4c32273b1e31bde099df5'
                'ed828085b084e","source_sha256":"e35cd19acb267c9b9d941a567da1742e'
                'fdf4394b1dde0778bc9fc5523057a879"},"window_assessments":8,"windo'
                'w_generations":7,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"pas'
                's","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":0.0005555555555555556,"threshold":36,"detail'
                '":"Observed value is within the configured '
                'maximum"},{"name":"consecutive_unhealthy","state":"pass","observ'
                'ed":0,"threshold":3,"detail":"Alert when the trailing unhealthy '
                "count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"pass","obse'
                'rved":0.0,"threshold":50,"detail":"Observed value is within the '
                'configured maximum"},{"name":"missing_pay_increase_pp","state":"'
                'pass","observed":-28.571429,"threshold":3,"detail":"Observed '
                "value is within the configured "
                'maximum"},{"name":"cumulative_missing_pay_drift_pp","state":"ale'
                'rt","observed":57.142857,"threshold":8,"detail":"Observed value '
                'exceeds the configured maximum"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="38c'
                '66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35cd19acb'
                '267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                '879"} 1796644917\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256'
                '="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a8'
                '79"} 7\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 8\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="'
                'e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                '879"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
        },
        "after_unrecorded_rollback": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:01:47+00:00","status":"alert","'
                'active_generation":7,"active_event_sha256":"dc7031e0190508821d91'
                '2748f6cff20261c6f625ae27d16ebc57f0b151014c5f","active_vintage":{'
                '"model_version":1,"registry_commit":"38c66b4c32273b1e31bde099df5'
                'ed828085b084e","source_sha256":"e35cd19acb267c9b9d941a567da1742e'
                'fdf4394b1dde0778bc9fc5523057a879"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"ale'
                'rt","observed":0,"threshold":1,"detail":"No verified assessment '
                "belongs to the current active release "
                'generation"},{"name":"assessment_age_hours","state":"unavailable'
                '","observed":null,"threshold":36,"detail":"No '
                "current-generation timestamp to evaluate "
                'freshness"},{"name":"consecutive_unhealthy","state":"unavailable'
                '","observed":null,"threshold":3,"detail":"No current-generation '
                "assessments for streak "
                'evaluation"},{"name":"unhealthy_share_percent","state":"unavaila'
                'ble","observed":null,"threshold":50,"detail":"No '
                "current-generation observations for sample-based unhealthy "
                'share"},{"name":"missing_pay_increase_pp","state":"unavailable",'
                '"observed":null,"threshold":3,"detail":"Adjacent release '
                "generations lack comparable missing-pay "
                'observations"},{"name":"cumulative_missing_pay_drift_pp","state"'
                ':"unavailable","observed":null,"threshold":8,"detail":"The '
                "window lacks a complete, measurable sequence of release "
                'generations"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="38c'
                '66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35cd19acb'
                '267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                '879"} 1796644907\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256'
                '="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a8'
                '79"} 7\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="'
                'e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                '879"} 5\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 2\n'
            ),
        },
        "before_the_latest": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:00:17+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"ale'
                'rt","observed":0,"threshold":1,"detail":"Latest assessment is '
                'future-dated"},{"name":"assessment_age_hours","state":"unavailab'
                'le","observed":null,"threshold":36,"detail":"No '
                "current-generation timestamp to evaluate "
                'freshness"},{"name":"consecutive_unhealthy","state":"unavailable'
                '","observed":null,"threshold":3,"detail":"No current-generation '
                "assessments for streak "
                'evaluation"},{"name":"unhealthy_share_percent","state":"unavaila'
                'ble","observed":null,"threshold":50,"detail":"No '
                "current-generation observations for sample-based unhealthy "
                'share"},{"name":"missing_pay_increase_pp","state":"unavailable",'
                '"observed":null,"threshold":3,"detail":"Adjacent release '
                "generations lack comparable missing-pay "
                'observations"},{"name":"cumulative_missing_pay_drift_pp","state"'
                ':"unavailable","observed":null,"threshold":8,"detail":"The '
                "window lacks a complete, measurable sequence of release "
                'generations"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644817\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 5\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 2\n'
            ),
        },
        "candidate": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:00:52+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-sensitive","last":20,"max_assessment_age_hours":24,"alert_'
                'after_unhealthy":2,"max_unhealthy_share_percent":40,"max_missing'
                '_pay_increase_pp":2,"max_cumulative_missing_pay_drift_pp":5},"po'
                'licy_sha256":"00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5'
                'f6963ce3f80b97","checks":[{"name":"active_assessment","state":"p'
                'ass","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":0.005,"threshold":24,"detail":"Observed '
                "value is within the configured "
                'maximum"},{"name":"consecutive_unhealthy","state":"alert","obser'
                'ved":2,"threshold":2,"detail":"Alert when the trailing '
                "unhealthy count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":40,"detail":"Observed value exceeds '
                'the configured maximum"},{"name":"missing_pay_increase_pp","stat'
                'e":"alert","observed":14.285714,"threshold":2,"detail":"Observed'
                " value exceeds the configured "
                'maximum"},{"name":"cumulative_missing_pay_drift_pp","state":"ale'
                'rt","observed":57.142857,"threshold":5,"detail":"Observed value '
                'exceeds the configured maximum"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644852\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 4\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-sen'
                'sitive",policy_sha256="00da2f58e1bfb47633f8a3af4ab34669421d1767d'
                'bf568feb5f6963ce3f80b97"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
        },
        "default": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:00:36+00:00","status":"ok","act'
                'ive_generation":6,"active_event_sha256":"14aa6cca79c898fe417756b'
                'f5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{"mo'
                'del_version":1,"registry_commit":"e07ee6e594cc0141959e144a514a78'
                '3b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65be5'
                '2143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"window_g'
                'enerations":6,"policy":{"schema_version":1,"name":"cli","last":5'
                '0,"max_assessment_age_hours":null,"alert_after_unhealthy":null,"'
                'max_unhealthy_share_percent":null,"max_missing_pay_increase_pp":'
                'null,"max_cumulative_missing_pay_drift_pp":null},"policy_sha256"'
                ':"d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f686'
                '44","checks":[{"name":"active_assessment","state":"pass","observ'
                'ed":1,"threshold":1,"detail":"Latest assessment matches the '
                'active event"},{"name":"assessment_age_hours","state":"skipped",'
                '"observed":0.0005555555555555556,"threshold":null,"detail":"Poli'
                'cy not configured"},{"name":"consecutive_unhealthy","state":"ski'
                'pped","observed":2,"threshold":null,"detail":"Policy not '
                'configured"},{"name":"unhealthy_share_percent","state":"skipped"'
                ',"observed":100.0,"threshold":null,"detail":"Policy not '
                'configured"},{"name":"missing_pay_increase_pp","state":"skipped"'
                ',"observed":14.285714,"threshold":null,"detail":"Policy not '
                'configured"},{"name":"cumulative_missing_pay_drift_pp","state":"'
                'skipped","observed":57.142857,"threshold":null,"detail":"Policy '
                'not configured"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644836\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="cli",policy_sha256='
                '"d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f6864'
                '4"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 3\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 3\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 3\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 3\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 3\n'
            ),
        },
        "example": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:00:44+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"pas'
                's","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":0.002777777777777778,"threshold":36,"detail"'
                ':"Observed value is within the configured '
                'maximum"},{"name":"consecutive_unhealthy","state":"pass","observ'
                'ed":2,"threshold":3,"detail":"Alert when the trailing unhealthy '
                "count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":50,"detail":"Observed value exceeds '
                'the configured maximum"},{"name":"missing_pay_increase_pp","stat'
                'e":"alert","observed":14.285714,"threshold":3,"detail":"Observed'
                " value exceeds the configured "
                'maximum"},{"name":"cumulative_missing_pay_drift_pp","state":"ale'
                'rt","observed":57.142857,"threshold":8,"detail":"Observed value '
                'exceeds the configured maximum"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644844\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 3\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
        },
        "example_36_hours_later": {
            "json": (
                '{"checked_at_utc":"2026-12-09T00:00:34+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"pas'
                's","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":36.0,"threshold":36,"detail":"Observed '
                "value is within the configured "
                'maximum"},{"name":"consecutive_unhealthy","state":"pass","observ'
                'ed":2,"threshold":3,"detail":"Alert when the trailing unhealthy '
                "count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":50,"detail":"Observed value exceeds '
                'the configured maximum"},{"name":"missing_pay_increase_pp","stat'
                'e":"alert","observed":14.285714,"threshold":3,"detail":"Observed'
                " value exceeds the configured "
                'maximum"},{"name":"cumulative_missing_pay_drift_pp","state":"ale'
                'rt","observed":57.142857,"threshold":8,"detail":"Observed value '
                'exceeds the configured maximum"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796774434\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 3\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
        },
        "example_37_hours_later": {
            "json": (
                '{"checked_at_utc":"2026-12-09T01:00:34+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"pas'
                's","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"alert","observed":37.0,"threshold":36,"detail":"Observed '
                "value exceeds the configured "
                'maximum"},{"name":"consecutive_unhealthy","state":"pass","observ'
                'ed":2,"threshold":3,"detail":"Alert when the trailing unhealthy '
                "count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":50,"detail":"Observed value exceeds '
                'the configured maximum"},{"name":"missing_pay_increase_pp","stat'
                'e":"alert","observed":14.285714,"threshold":3,"detail":"Observed'
                " value exceeds the configured "
                'maximum"},{"name":"cumulative_missing_pay_drift_pp","state":"ale'
                'rt","observed":57.142857,"threshold":8,"detail":"Observed value '
                'exceeds the configured maximum"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796778034\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 4\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
        },
        "example_in_another_zone": {
            "json": (
                '{"checked_at_utc":"2026-12-07T13:00:34+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":7,"windo'
                'w_generations":6,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"pas'
                's","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":1.0,"threshold":36,"detail":"Observed value '
                "is within the configured "
                'maximum"},{"name":"consecutive_unhealthy","state":"pass","observ'
                'ed":2,"threshold":3,"detail":"Alert when the trailing unhealthy '
                "count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":50,"detail":"Observed value exceeds '
                'the configured maximum"},{"name":"missing_pay_increase_pp","stat'
                'e":"alert","observed":14.285714,"threshold":3,"detail":"Observed'
                " value exceeds the configured "
                'maximum"},{"name":"cumulative_missing_pay_drift_pp","state":"ale'
                'rt","observed":57.142857,"threshold":8,"detail":"Observed value '
                'exceeds the configured maximum"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796648434\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 7\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 3\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
        },
        "invalid_override": (
            "HistoryAlertError: last must be an integer from 1 to 1000 <- "
            "AlertPolicyError: last must be an integer from 1 to 1000"
        ),
        "invalid_share": (
            "HistoryAlertError: max_unhealthy_share_percent cannot exceed "
            "100 <- AlertPolicyError: max_unhealthy_share_percent cannot exceed 100"
        ),
        "last_one": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:01:36+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":1,"windo'
                'w_generations":1,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-sensitive","last":1,"max_assessment_age_hours":24,"alert_a'
                'fter_unhealthy":2,"max_unhealthy_share_percent":40,"max_missing_'
                'pay_increase_pp":2,"max_cumulative_missing_pay_drift_pp":5},"pol'
                'icy_sha256":"682c8bf49db00687a79e56d67481dada4b6e7490315b311d726'
                'd3f50b85ff1c4","checks":[{"name":"active_assessment","state":"pa'
                'ss","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":0.017222222222222222,"threshold":24,"detail"'
                ':"Observed value is within the configured '
                'maximum"},{"name":"consecutive_unhealthy","state":"pass","observ'
                'ed":1,"threshold":2,"detail":"Alert when the trailing unhealthy '
                "count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":40,"detail":"Observed value exceeds '
                'the configured maximum"},{"name":"missing_pay_increase_pp","stat'
                'e":"unavailable","observed":null,"threshold":2,"detail":"Adjacen'
                "t release generations lack comparable missing-pay "
                'observations"},{"name":"cumulative_missing_pay_drift_pp","state"'
                ':"unavailable","observed":null,"threshold":5,"detail":"The '
                "window lacks a complete, measurable sequence of release "
                'generations"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644896\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 2\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-sen'
                'sitive",policy_sha256="682c8bf49db00687a79e56d67481dada4b6e74903'
                '15b311d726d3f50b85ff1c4"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 2\n'
            ),
        },
        "naive_reference": "HistoryAlertError: alert reference time must be timezone-aware",
        "no_records": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:01:45+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":0,"windo'
                'w_generations":0,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":50,"max_assessment_age_hours":36,"alert_af'
                'ter_unhealthy":3,"max_unhealthy_share_percent":50,"max_missing_p'
                'ay_increase_pp":3,"max_cumulative_missing_pay_drift_pp":8},"poli'
                'cy_sha256":"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f'
                '1da1fa7bca5b","checks":[{"name":"active_assessment","state":"ale'
                'rt","observed":0,"threshold":1,"detail":"No verified assessment '
                "belongs to the current active release "
                'generation"},{"name":"assessment_age_hours","state":"unavailable'
                '","observed":null,"threshold":36,"detail":"No '
                "current-generation timestamp to evaluate "
                'freshness"},{"name":"consecutive_unhealthy","state":"unavailable'
                '","observed":null,"threshold":3,"detail":"No current-generation '
                "assessments for streak "
                'evaluation"},{"name":"unhealthy_share_percent","state":"unavaila'
                'ble","observed":null,"threshold":50,"detail":"No '
                "current-generation observations for sample-based unhealthy "
                'share"},{"name":"missing_pay_increase_pp","state":"unavailable",'
                '"observed":null,"threshold":3,"detail":"Adjacent release '
                "generations lack comparable missing-pay "
                'observations"},{"name":"cumulative_missing_pay_drift_pp","state"'
                ':"unavailable","observed":null,"threshold":8,"detail":"The '
                "window lacks a complete, measurable sequence of release "
                'generations"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644905\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 5\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 2\n'
            ),
        },
        "no_release": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:01:44+00:00","status":"alert","'
                'active_generation":null,"active_event_sha256":null,"active_vinta'
                'ge":null,"window_assessments":0,"window_generations":0,"policy":'
                '{"schema_version":1,"name":"ons-pay-quality-example","last":50,"'
                'max_assessment_age_hours":36,"alert_after_unhealthy":3,"max_unhe'
                'althy_share_percent":50,"max_missing_pay_increase_pp":3,"max_cum'
                'ulative_missing_pay_drift_pp":8},"policy_sha256":"2aeb20c7e50a3d'
                '3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b","checks":[{"'
                'name":"active_assessment","state":"alert","observed":0,"threshol'
                'd":1,"detail":"No verified assessment belongs to the current '
                'active release generation"},{"name":"assessment_age_hours","stat'
                'e":"unavailable","observed":null,"threshold":36,"detail":"No '
                "current-generation timestamp to evaluate "
                'freshness"},{"name":"consecutive_unhealthy","state":"unavailable'
                '","observed":null,"threshold":3,"detail":"No current-generation '
                "assessments for streak "
                'evaluation"},{"name":"unhealthy_share_percent","state":"unavaila'
                'ble","observed":null,"threshold":50,"detail":"No '
                "current-generation observations for sample-based unhealthy "
                'share"},{"name":"missing_pay_increase_pp","state":"unavailable",'
                '"observed":null,"threshold":3,"detail":"Adjacent release '
                "generations lack comparable missing-pay "
                'observations"},{"name":"cumulative_missing_pay_drift_pp","state"'
                ':"unavailable","observed":null,"threshold":8,"detail":"The '
                "window lacks a complete, measurable sequence of release "
                'generations"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                "dpl_ons_pay_history_alert 1\n"
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                "dpl_ons_pay_history_unavailable 0\n"
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                "dpl_ons_pay_history_checked_at_seconds 1796644904\n"
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                "dpl_ons_pay_history_assessments 0\n"
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                "dpl_ons_pay_history_checks_alerting 1\n"
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                "dpl_ons_pay_history_checks_unavailable 5\n"
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                '4116fd49f1da1fa7bca5b"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 2\n'
            ),
        },
        "overrides": {
            "json": (
                '{"checked_at_utc":"2026-12-07T12:01:28+00:00","status":"alert","'
                'active_generation":6,"active_event_sha256":"14aa6cca79c898fe4177'
                '56bf5db72938c545ebcc739a13cec68b2c8bf098c370","active_vintage":{'
                '"model_version":1,"registry_commit":"e07ee6e594cc0141959e144a514'
                'a783b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65'
                'be52143d5940aa73dca8260828ff2bfc"},"window_assessments":2,"windo'
                'w_generations":1,"policy":{"schema_version":1,"name":"ons-pay-qu'
                'ality-example","last":2,"max_assessment_age_hours":1,"alert_afte'
                'r_unhealthy":1,"max_unhealthy_share_percent":0,"max_missing_pay_'
                'increase_pp":20,"max_cumulative_missing_pay_drift_pp":100},"poli'
                'cy_sha256":"7a8d084b394a52c8f1ec7deb3a5ce16bb100e62c3b9f06e25896'
                '14cd27fe1fe4","checks":[{"name":"active_assessment","state":"pas'
                's","observed":1,"threshold":1,"detail":"Latest assessment '
                'matches the active event"},{"name":"assessment_age_hours","state'
                '":"pass","observed":0.015,"threshold":1,"detail":"Observed '
                "value is within the configured "
                'maximum"},{"name":"consecutive_unhealthy","state":"alert","obser'
                'ved":2,"threshold":1,"detail":"Alert when the trailing '
                "unhealthy count reaches the configured "
                'minimum"},{"name":"unhealthy_share_percent","state":"alert","obs'
                'erved":100.0,"threshold":0,"detail":"Observed value exceeds the '
                'configured maximum"},{"name":"missing_pay_increase_pp","state":"'
                'unavailable","observed":null,"threshold":20,"detail":"Adjacent '
                "release generations lack comparable missing-pay "
                'observations"},{"name":"cumulative_missing_pay_drift_pp","state"'
                ':"unavailable","observed":null,"threshold":100,"detail":"The '
                "window lacks a complete, measurable sequence of release "
                'generations"}]}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="e07'
                'ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7395315'
                '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644888\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256'
                '="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                'fc"} 6\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b7'
                '3953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 2\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 2\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 2\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                'mple",policy_sha256="7a8d084b394a52c8f1ec7deb3a5ce16bb100e62c3b9'
                'f06e2589614cd27fe1fe4"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 1\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 2\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 2\n'
            ),
        },
    },
    "cli": {
        "before_release": {
            "alerts": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T12:00:16+00:00",\n'
                    '  "status": "alert",\n'
                    '  "active_generation": null,\n'
                    '  "active_event_sha256": null,\n'
                    '  "active_vintage": null,\n'
                    '  "window_assessments": 0,\n'
                    '  "window_generations": 0,\n'
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": 36,\n'
                    '    "alert_after_unhealthy": 3,\n'
                    '    "max_unhealthy_share_percent": 50,\n'
                    '    "max_missing_pay_increase_pp": 3,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 8\n'
                    "  },\n"
                    '  "policy_sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894'
                    '116fd49f1da1fa7bca5b",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "active_assessment",\n'
                    '      "state": "alert",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "No verified assessment belongs to the current '
                    'active release generation"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "assessment_age_hours",\n'
                    '      "state": "unavailable",\n'
                    '      "observed": null,\n'
                    '      "threshold": 36,\n'
                    '      "detail": "No current-generation timestamp to evaluate '
                    'freshness"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "consecutive_unhealthy",\n'
                    '      "state": "unavailable",\n'
                    '      "observed": null,\n'
                    '      "threshold": 3,\n'
                    '      "detail": "No current-generation assessments for streak '
                    'evaluation"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "unhealthy_share_percent",\n'
                    '      "state": "unavailable",\n'
                    '      "observed": null,\n'
                    '      "threshold": 50,\n'
                    '      "detail": "No current-generation observations for '
                    'sample-based unhealthy share"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_increase_pp",\n'
                    '      "state": "unavailable",\n'
                    '      "observed": null,\n'
                    '      "threshold": 3,\n'
                    '      "detail": "Adjacent release generations lack comparable '
                    'missing-pay observations"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "cumulative_missing_pay_drift_pp",\n'
                    '      "state": "unavailable",\n'
                    '      "observed": null,\n'
                    '      "threshold": 8,\n'
                    '      "detail": "The window lacks a complete, measurable '
                    'sequence of release generations"\n'
                    "    }\n"
                    "  ]\n"
                    "}\n"
                ),
            },
            "alerts_prometheus": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "# HELP dpl_ons_pay_history_alert One or more history policies "
                    "emitted an alert (1=yes).\n"
                    "# TYPE dpl_ons_pay_history_alert gauge\n"
                    "dpl_ons_pay_history_alert 1\n"
                    "# HELP dpl_ons_pay_history_unavailable History evidence is "
                    "insufficient without a stronger alert (1=yes).\n"
                    "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                    "dpl_ons_pay_history_unavailable 0\n"
                    "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                    "timestamp of alert evaluation.\n"
                    "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                    "dpl_ons_pay_history_checked_at_seconds 1796644817\n"
                    "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                    "the selected observation window.\n"
                    "# TYPE dpl_ons_pay_history_assessments gauge\n"
                    "dpl_ons_pay_history_assessments 0\n"
                    "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                    "history alert checks.\n"
                    "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                    "dpl_ons_pay_history_checks_alerting 1\n"
                    "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                    "unmeasurable configured history checks.\n"
                    "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                    "dpl_ons_pay_history_checks_unavailable 0\n"
                    "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                    "effective alert policy.\n"
                    "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                    'dpl_ons_pay_history_policy_info{policy_name="cli",policy_sha256='
                    '"d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f6864'
                    '4"} 1\n'
                    "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                    "alert, 2 unavailable, 3 skipped.\n"
                    "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                    'dpl_ons_pay_history_policy_state{policy="active_assessment"} 1\n'
                    'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 3\n'
                    'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 3\n'
                    'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 3\n'
                    'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 3\n'
                    'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                    'drift_pp"} 3\n'
                ),
            },
            "assess": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: no active release; "
                    "bootstrap a pinned vintage first"
                ),
                "stdout": "",
            },
            "compare": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "total_records": 0,\n'
                    '  "replay_last": 50,\n'
                    '  "baseline_policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": 36,\n'
                    '    "alert_after_unhealthy": 3,\n'
                    '    "max_unhealthy_share_percent": 50,\n'
                    '    "max_missing_pay_increase_pp": 3,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 8\n'
                    "  },\n"
                    '  "baseline_policy_sha256": '
                    '"2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b",\n'
                    '  "candidate_policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-sensitive",\n'
                    '    "last": 20,\n'
                    '    "max_assessment_age_hours": 24,\n'
                    '    "alert_after_unhealthy": 2,\n'
                    '    "max_unhealthy_share_percent": 40,\n'
                    '    "max_missing_pay_increase_pp": 2,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 5\n'
                    "  },\n"
                    '  "candidate_policy_sha256": '
                    '"00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97",\n'
                    '  "summary": {\n'
                    '    "evaluated": 0,\n'
                    '    "status_unchanged": 0,\n'
                    '    "status_changed": 0,\n'
                    '    "check_evidence_changed": 0,\n'
                    '    "alert_added": 0,\n'
                    '    "alert_cleared": 0,\n'
                    '    "alert_to_unavailable": 0,\n'
                    '    "became_unavailable": 0,\n'
                    '    "no_longer_unavailable": 0,\n'
                    '    "first_checked_at_utc": null,\n'
                    '    "last_checked_at_utc": null\n'
                    "  },\n"
                    '  "transitions": [\n'
                    "    {\n"
                    '      "baseline": "ok",\n'
                    '      "candidate": "ok",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "ok",\n'
                    '      "candidate": "alert",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "ok",\n'
                    '      "candidate": "unavailable",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "alert",\n'
                    '      "candidate": "ok",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "alert",\n'
                    '      "candidate": "alert",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "alert",\n'
                    '      "candidate": "unavailable",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "unavailable",\n'
                    '      "candidate": "ok",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "unavailable",\n'
                    '      "candidate": "alert",\n'
                    '      "checkpoints": 0\n'
                    "    },\n"
                    "    {\n"
                    '      "baseline": "unavailable",\n'
                    '      "candidate": "unavailable",\n'
                    '      "checkpoints": 0\n'
                    "    }\n"
                    "  ],\n"
                    '  "points": []\n'
                    "}\n"
                ),
            },
            "replay": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "total_records": 0,\n'
                    '  "replay_last": 50,\n'
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": 36,\n'
                    '    "alert_after_unhealthy": 3,\n'
                    '    "max_unhealthy_share_percent": 50,\n'
                    '    "max_missing_pay_increase_pp": 3,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 8\n'
                    "  },\n"
                    '  "policy_sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894'
                    '116fd49f1da1fa7bca5b",\n'
                    '  "summary": {\n'
                    '    "evaluated": 0,\n'
                    '    "ok": 0,\n'
                    '    "alert": 0,\n'
                    '    "unavailable": 0,\n'
                    '    "first_checked_at_utc": null,\n'
                    '    "last_checked_at_utc": null\n'
                    "  },\n"
                    '  "points": []\n'
                    "}\n"
                ),
            },
            "rollback_preview": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: no matching active "
                    "generation for rollback"
                ),
                "stdout": "",
            },
            "status": {
                "status": 0,
                "stderr": "",
                "stdout": '{\n  "active": null\n}\n',
            },
            "trends": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "total_records": 0,\n'
                    '  "summary": {\n'
                    '    "assessments": 0,\n'
                    '    "generations": 0,\n'
                    '    "healthy_assessments": 0,\n'
                    '    "unhealthy_assessments": 0,\n'
                    '    "healthy_to_unhealthy": 0,\n'
                    '    "unhealthy_to_healthy": 0,\n'
                    '    "rollback_reviews": 0,\n'
                    '    "first_checked_at_utc": null,\n'
                    '    "last_checked_at_utc": null,\n'
                    '    "missing_pay_change_pp": null\n'
                    "  },\n"
                    '  "by_generation": [],\n'
                    '  "samples": []\n'
                    "}\n"
                ),
            },
        },
        "bootstrap": {
            "apply": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "bootstrap",\n'
                    '  "expected_generation": 0,\n'
                    '  "baseline": null,\n'
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": true,\n'
                    '  "comparison": null\n'
                    "}\n"
                ),
            },
            "assess": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "generation": 1,\n'
                    '  "event_sha256": "58d93e764cd396168bf8c8cdaa86893cbdc8112df39d4'
                    '733150984d6e8a04f5f",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "active_monitor": {\n'
                    '    "checked_at_utc": "2026-12-07T12:00:19+00:00",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "status": "healthy",\n'
                    '    "checks": [\n'
                    "      {\n"
                    '        "name": "curation_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Pinned receipts/hashes match"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "table_contract",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Silver/Gold row, schema, and lineage checks '
                    'passed"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "source_freshness",\n'
                    '        "state": "pass",\n'
                    '        "observed": 11,\n'
                    '        "threshold": 30,\n'
                    '        "detail": "Source retrieval age within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_rate",\n'
                    '        "state": "pass",\n'
                    '        "observed": 14.285714285714286,\n'
                    '        "threshold": 20.0,\n'
                    '        "detail": "Missing pay share within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_audit_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": null,\n'
                    '        "detail": "Refresh audit log passed schema/identity checks"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "last_batch",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Latest refresh batch succeeded"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "vintage_refresh_success",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Selected vintage has a successful refresh audit"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_recency",\n'
                    '        "state": "skipped",\n'
                    '        "observed": 0.001388888888888889,\n'
                    '        "threshold": null,\n'
                    '        "detail": "No refresh-age SLA configured"\n'
                    "      }\n"
                    "    ],\n"
                    '    "metrics": {\n'
                    '      "curation_integrity": 1,\n'
                    '      "table_integrity": 1,\n'
                    '      "source_age_days": 11,\n'
                    '      "source_rows": 7,\n'
                    '      "rows_without_pay": 1,\n'
                    '      "missing_pay_percent": 14.285714285714286,\n'
                    '      "geography_year_rows": 5,\n'
                    '      "local_authority_yoy_rows": 6,\n'
                    '      "refresh_audit_integrity": 1,\n'
                    '      "last_batch_success": 1,\n'
                    '      "last_vintage_refresh_age_hours": 0.001388888888888889\n'
                    "    },\n"
                    '    "latest_batch_run_id": "00000000000000000000000000000001",\n'
                    '    "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000001"\n'
                    "  },\n"
                    '  "failed_checks": [],\n'
                    '  "advice": {\n'
                    '    "action": "keep",\n'
                    '    "reason": "Active release passes every configured check.",\n'
                    '    "to_generation": null,\n'
                    '    "target": null,\n'
                    '    "reviewed_candidates": []\n'
                    "  }\n"
                    "}\n"
                ),
            },
            "assess_recorded": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "generation": 1,\n'
                    '  "event_sha256": "58d93e764cd396168bf8c8cdaa86893cbdc8112df39d4'
                    '733150984d6e8a04f5f",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "active_monitor": {\n'
                    '    "checked_at_utc": "2026-12-07T12:00:20+00:00",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "status": "healthy",\n'
                    '    "checks": [\n'
                    "      {\n"
                    '        "name": "curation_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Pinned receipts/hashes match"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "table_contract",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Silver/Gold row, schema, and lineage checks '
                    'passed"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "source_freshness",\n'
                    '        "state": "pass",\n'
                    '        "observed": 11,\n'
                    '        "threshold": 30,\n'
                    '        "detail": "Source retrieval age within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_rate",\n'
                    '        "state": "pass",\n'
                    '        "observed": 14.285714285714286,\n'
                    '        "threshold": 20.0,\n'
                    '        "detail": "Missing pay share within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_audit_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": null,\n'
                    '        "detail": "Refresh audit log passed schema/identity checks"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "last_batch",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Latest refresh batch succeeded"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "vintage_refresh_success",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Selected vintage has a successful refresh audit"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_recency",\n'
                    '        "state": "skipped",\n'
                    '        "observed": 0.0016666666666666668,\n'
                    '        "threshold": null,\n'
                    '        "detail": "No refresh-age SLA configured"\n'
                    "      }\n"
                    "    ],\n"
                    '    "metrics": {\n'
                    '      "curation_integrity": 1,\n'
                    '      "table_integrity": 1,\n'
                    '      "source_age_days": 11,\n'
                    '      "source_rows": 7,\n'
                    '      "rows_without_pay": 1,\n'
                    '      "missing_pay_percent": 14.285714285714286,\n'
                    '      "geography_year_rows": 5,\n'
                    '      "local_authority_yoy_rows": 6,\n'
                    '      "refresh_audit_integrity": 1,\n'
                    '      "last_batch_success": 1,\n'
                    '      "last_vintage_refresh_age_hours": 0.0016666666666666668\n'
                    "    },\n"
                    '    "latest_batch_run_id": "00000000000000000000000000000001",\n'
                    '    "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000001"\n'
                    "  },\n"
                    '  "failed_checks": [],\n'
                    '  "advice": {\n'
                    '    "action": "keep",\n'
                    '    "reason": "Active release passes every configured check.",\n'
                    '    "to_generation": null,\n'
                    '    "target": null,\n'
                    '    "reviewed_candidates": []\n'
                    "  },\n"
                    '  "record_sha256": "c32e19a0a44974394a503e2d9d5b41a68bf50b6583b8'
                    '8ce3a4cfc4ee5a5c6bca"\n'
                    "}\n"
                ),
            },
            "assess_recorded_again": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 6092,
                    "sha256": "29b9a00f202bbb33f7c31eb8888a59e0ee341b7a52df1f7b678ddfdf011e0937",
                },
            },
            "preview": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "bootstrap",\n'
                    '  "expected_generation": 0,\n'
                    '  "baseline": null,\n'
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": false,\n'
                    '  "comparison": null\n'
                    "}\n"
                ),
            },
            "preview_without_bootstrap": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: first activation "
                    "requires explicit --bootstrap"
                ),
                "stdout": "",
            },
            "status": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "active": {\n'
                    '    "generation": 1,\n'
                    '    "active": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "event_sha256": "58d93e764cd396168bf8c8cdaa86893cbdc8112df39'
                    'd4733150984d6e8a04f5f",\n'
                    '    "events": [\n'
                    "      {\n"
                    '        "generation": 1,\n'
                    '        "action": "bootstrap",\n'
                    '        "created_at_utc": "2026-12-07T12:00:18+00:00",\n'
                    '        "from_vintage": null,\n'
                    '        "to_vintage": {\n'
                    '          "model_version": 1,\n'
                    '          "registry_commit": '
                    '"38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '          "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "        },\n"
                    '        "previous_event_sha256": null,\n'
                    '        "reason": "Start",\n'
                    '        "comparison": null\n'
                    "      }\n"
                    "    ]\n"
                    "  }\n"
                    "}\n"
                ),
            },
        },
        "metrics_files": [
            "alerts.prom",
            "assess.prom",
        ],
        "reads": {
            "alerts_default": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T12:00:54+00:00",\n'
                    '  "status": "ok",\n'
                    '  "active_generation": 4,\n'
                    '  "active_event_sha256": '
                    '"2c528a61bc4c81534effb28cf97aa34a12a7c12c208b0f6b918b5381c826d206",\n'
                    '  "active_vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "window_assessments": 6,\n'
                    '  "window_generations": 4,\n'
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "cli",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": null,\n'
                    '    "alert_after_unhealthy": null,\n'
                    '    "max_unhealthy_share_percent": null,\n'
                    '    "max_missing_pay_increase_pp": null,\n'
                    '    "max_cumulative_missing_pay_drift_pp": null\n'
                    "  },\n"
                    '  "policy_sha256": "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba'
                    '01de69b351a157f68644",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "active_assessment",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest assessment matches the active event"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "assessment_age_hours",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 0.005555555555555556,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Policy not configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "consecutive_unhealthy",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 0,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Policy not configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "unhealthy_share_percent",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 0.0,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Policy not configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_increase_pp",\n'
                    '      "state": "skipped",\n'
                    '      "observed": -28.571429,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Policy not configured"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "cumulative_missing_pay_drift_pp",\n'
                    '      "state": "skipped",\n'
                    '      "observed": 28.571429,\n'
                    '      "threshold": null,\n'
                    '      "detail": "Policy not configured"\n'
                    "    }\n"
                    "  ]\n"
                    "}\n"
                ),
            },
            "alerts_overrides": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T12:01:08+00:00",\n'
                    '  "status": "ok",\n'
                    '  "active_generation": 4,\n'
                    '  "active_event_sha256": '
                    '"2c528a61bc4c81534effb28cf97aa34a12a7c12c208b0f6b918b5381c826d206",\n'
                    '  "active_vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "window_assessments": 3,\n'
                    '  "window_generations": 2,\n'
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 3,\n'
                    '    "max_assessment_age_hours": 1.0,\n'
                    '    "alert_after_unhealthy": 1,\n'
                    '    "max_unhealthy_share_percent": 100.0,\n'
                    '    "max_missing_pay_increase_pp": 50.0,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 50.0\n'
                    "  },\n"
                    '  "policy_sha256": "7608b69bdbaeb1e2fb436ca16245d941ae66fdca1be5'
                    '62c2eee64fb80b19ad6c",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "active_assessment",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest assessment matches the active event"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "assessment_age_hours",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.009444444444444445,\n'
                    '      "threshold": 1.0,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "consecutive_unhealthy",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Alert when the trailing unhealthy count '
                    'reaches the configured minimum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "unhealthy_share_percent",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.0,\n'
                    '      "threshold": 100.0,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_increase_pp",\n'
                    '      "state": "pass",\n'
                    '      "observed": -28.571429,\n'
                    '      "threshold": 50.0,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "cumulative_missing_pay_drift_pp",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.0,\n'
                    '      "threshold": 50.0,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    }\n"
                    "  ]\n"
                    "}\n"
                ),
            },
            "alerts_policy": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "checked_at_utc": "2026-12-07T12:01:01+00:00",\n'
                    '  "status": "alert",\n'
                    '  "active_generation": 4,\n'
                    '  "active_event_sha256": '
                    '"2c528a61bc4c81534effb28cf97aa34a12a7c12c208b0f6b918b5381c826d206",\n'
                    '  "active_vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "window_assessments": 6,\n'
                    '  "window_generations": 4,\n'
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": 36,\n'
                    '    "alert_after_unhealthy": 3,\n'
                    '    "max_unhealthy_share_percent": 50,\n'
                    '    "max_missing_pay_increase_pp": 3,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 8\n'
                    "  },\n"
                    '  "policy_sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894'
                    '116fd49f1da1fa7bca5b",\n'
                    '  "checks": [\n'
                    "    {\n"
                    '      "name": "active_assessment",\n'
                    '      "state": "pass",\n'
                    '      "observed": 1,\n'
                    '      "threshold": 1,\n'
                    '      "detail": "Latest assessment matches the active event"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "assessment_age_hours",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.0075,\n'
                    '      "threshold": 36,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "consecutive_unhealthy",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0,\n'
                    '      "threshold": 3,\n'
                    '      "detail": "Alert when the trailing unhealthy count '
                    'reaches the configured minimum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "unhealthy_share_percent",\n'
                    '      "state": "pass",\n'
                    '      "observed": 0.0,\n'
                    '      "threshold": 50,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "missing_pay_increase_pp",\n'
                    '      "state": "pass",\n'
                    '      "observed": -28.571429,\n'
                    '      "threshold": 3,\n'
                    '      "detail": "Observed value is within the configured maximum"\n'
                    "    },\n"
                    "    {\n"
                    '      "name": "cumulative_missing_pay_drift_pp",\n'
                    '      "state": "alert",\n'
                    '      "observed": 28.571429,\n'
                    '      "threshold": 8,\n'
                    '      "detail": "Observed value exceeds the configured maximum"\n'
                    "    }\n"
                    "  ]\n"
                    "}\n"
                ),
            },
            "alerts_prometheus": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "# HELP dpl_ons_pay_history_alert One or more history policies "
                    "emitted an alert (1=yes).\n"
                    "# TYPE dpl_ons_pay_history_alert gauge\n"
                    'dpl_ons_pay_history_alert{model_version="1",registry_commit="38c'
                    '66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35cd19acb'
                    '267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                    "# HELP dpl_ons_pay_history_unavailable History evidence is "
                    "insufficient without a stronger alert (1=yes).\n"
                    "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                    'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                    't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                    'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 0\n'
                    "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                    "timestamp of alert evaluation.\n"
                    "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                    'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                    'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                    '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                    '879"} 1796644875\n'
                    "# HELP dpl_ons_pay_history_active_generation Current manually "
                    "activated release generation.\n"
                    "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                    'dpl_ons_pay_history_active_generation{model_version="1",registry'
                    '_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256'
                    '="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a8'
                    '79"} 4\n'
                    "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                    "the selected observation window.\n"
                    "# TYPE dpl_ons_pay_history_assessments gauge\n"
                    'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                    't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                    'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 6\n'
                    "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                    "history alert checks.\n"
                    "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                    'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                    'ommit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="'
                    'e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                    "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                    "unmeasurable configured history checks.\n"
                    "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                    'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                    'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                    '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                    '879"} 0\n'
                    "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                    "effective alert policy.\n"
                    "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                    'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-exa'
                    'mple",policy_sha256="2aeb20c7e50a3d3a66f9d64a54aaf1a290288b62089'
                    '4116fd49f1da1fa7bca5b"} 1\n'
                    "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                    "alert, 2 unavailable, 3 skipped.\n"
                    "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                    'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                    'drift_pp"} 1\n'
                ),
            },
            "alerts_textfile": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "# HELP dpl_ons_pay_history_alert One or more history policies "
                    "emitted an alert (1=yes).\n"
                    "# TYPE dpl_ons_pay_history_alert gauge\n"
                    'dpl_ons_pay_history_alert{model_version="1",registry_commit="38c'
                    '66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35cd19acb'
                    '267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                    "# HELP dpl_ons_pay_history_unavailable History evidence is "
                    "insufficient without a stronger alert (1=yes).\n"
                    "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                    'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                    't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                    'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 0\n'
                    "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                    "timestamp of alert evaluation.\n"
                    "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                    'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                    'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                    '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                    '879"} 1796644882\n'
                    "# HELP dpl_ons_pay_history_active_generation Current manually "
                    "activated release generation.\n"
                    "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                    'dpl_ons_pay_history_active_generation{model_version="1",registry'
                    '_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256'
                    '="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a8'
                    '79"} 4\n'
                    "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                    "the selected observation window.\n"
                    "# TYPE dpl_ons_pay_history_assessments gauge\n"
                    'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                    't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                    'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 6\n'
                    "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                    "history alert checks.\n"
                    "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                    'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                    'ommit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="'
                    'e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                    "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                    "unmeasurable configured history checks.\n"
                    "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                    'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                    'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                    '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                    '879"} 0\n'
                    "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                    "effective alert policy.\n"
                    "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                    'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-sen'
                    'sitive",policy_sha256="00da2f58e1bfb47633f8a3af4ab34669421d1767d'
                    'bf568feb5f6963ce3f80b97"} 1\n'
                    "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                    "alert, 2 unavailable, 3 skipped.\n"
                    "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                    'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 0\n'
                    'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                    'drift_pp"} 1\n'
                ),
            },
            "alerts_textfile_content": (
                "# HELP dpl_ons_pay_history_alert One or more history policies "
                "emitted an alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_alert gauge\n"
                'dpl_ons_pay_history_alert{model_version="1",registry_commit="38c'
                '66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35cd19acb'
                '267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                "# HELP dpl_ons_pay_history_unavailable History evidence is "
                "insufficient without a stronger alert (1=yes).\n"
                "# TYPE dpl_ons_pay_history_unavailable gauge\n"
                'dpl_ons_pay_history_unavailable{model_version="1",registry_commi'
                't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 0\n'
                "# HELP dpl_ons_pay_history_checked_at_seconds UTC Unix "
                "timestamp of alert evaluation.\n"
                "# TYPE dpl_ons_pay_history_checked_at_seconds gauge\n"
                'dpl_ons_pay_history_checked_at_seconds{model_version="1",registr'
                'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                '879"} 1796644882\n'
                "# HELP dpl_ons_pay_history_active_generation Current manually "
                "activated release generation.\n"
                "# TYPE dpl_ons_pay_history_active_generation gauge\n"
                'dpl_ons_pay_history_active_generation{model_version="1",registry'
                '_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256'
                '="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a8'
                '79"} 4\n'
                "# HELP dpl_ons_pay_history_assessments Validated assessments in "
                "the selected observation window.\n"
                "# TYPE dpl_ons_pay_history_assessments gauge\n"
                'dpl_ons_pay_history_assessments{model_version="1",registry_commi'
                't="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="e35c'
                'd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 6\n'
                "# HELP dpl_ons_pay_history_checks_alerting Number of triggered "
                "history alert checks.\n"
                "# TYPE dpl_ons_pay_history_checks_alerting gauge\n"
                'dpl_ons_pay_history_checks_alerting{model_version="1",registry_c'
                'ommit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha256="'
                'e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"} 1\n'
                "# HELP dpl_ons_pay_history_checks_unavailable Number of "
                "unmeasurable configured history checks.\n"
                "# TYPE dpl_ons_pay_history_checks_unavailable gauge\n"
                'dpl_ons_pay_history_checks_unavailable{model_version="1",registr'
                'y_commit="38c66b4c32273b1e31bde099df5ed828085b084e",source_sha25'
                '6="e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a'
                '879"} 0\n'
                "# HELP dpl_ons_pay_history_policy_info Fingerprint of the "
                "effective alert policy.\n"
                "# TYPE dpl_ons_pay_history_policy_info gauge\n"
                'dpl_ons_pay_history_policy_info{policy_name="ons-pay-quality-sen'
                'sitive",policy_sha256="00da2f58e1bfb47633f8a3af4ab34669421d1767d'
                'bf568feb5f6963ce3f80b97"} 1\n'
                "# HELP dpl_ons_pay_history_policy_state Policy state: 0 pass, 1 "
                "alert, 2 unavailable, 3 skipped.\n"
                "# TYPE dpl_ons_pay_history_policy_state gauge\n"
                'dpl_ons_pay_history_policy_state{policy="active_assessment"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="assessment_age_hours"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="consecutive_unhealthy"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="unhealthy_share_percent"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="missing_pay_increase_pp"} 0\n'
                'dpl_ons_pay_history_policy_state{policy="cumulative_missing_pay_'
                'drift_pp"} 1\n'
            ),
            "compare": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 40071,
                    "sha256": "406a66b041c284e49b7e59a32dd53494d75654b39c4deb617c49cc29504185a9",
                },
            },
            "compare_csv": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 4470,
                    "sha256": "cacf91a1ba96e488b2d69163914b382561bdc689e310050594a34bd105006ca9",
                },
            },
            "compare_gate": {
                "status": 1,
                "stderr": "",
                "stdout": {
                    "characters": 41240,
                    "sha256": "ab573012bd6b96cde14201c9f488ed1ba0b2fcfcafca76f28ece9b22564db682",
                },
            },
            "compare_loose_gate": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 21568,
                    "sha256": "58ed8acc153a333dc6ac100eb5ed936b2f093685392e62ec9b289bb60de00a1b",
                },
            },
            "replay": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 12398,
                    "sha256": "7e1b5e0d153020cbefea00130736b549c075dcc0291d31380f8157bfc60c8397",
                },
            },
            "replay_csv": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                    "56,model_version,registry_commit,source_sha256,recorded_health_s"
                    "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                    "ble_policies,active_assessment_state,assessment_age_hours_state,"
                    "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                    "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
                    "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                    ",d30337f47ee6aeab4a4ecdb379d88332665496fb55b9864594d70aac16a9939"
                    "6,2026-12-07T12:00:29+00:00,3,8f711903a9fffe2a32236137d48e50a47e"
                    "1a0c1aaa9af5a149ccd5b203b28361,1,e07ee6e594cc0141959e144a514a783"
                    "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                    "0828ff2bfc,unhealthy,alert,4,unhealthy_share_percent;missing_pay"
                    "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                    "rt,alert,alert\n"
                    "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                    ",acc0c83c6b8db7a9092f806939ffe84a4e2a323f30f4adc15ea75dc7d21e53f"
                    "6,2026-12-07T12:00:31+00:00,3,8f711903a9fffe2a32236137d48e50a47e"
                    "1a0c1aaa9af5a149ccd5b203b28361,1,e07ee6e594cc0141959e144a514a783"
                    "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                    "0828ff2bfc,unhealthy,alert,5,consecutive_unhealthy;unhealthy_sha"
                    "re_percent;missing_pay_increase_pp;cumulative_missing_pay_drift_"
                    "pp,,pass,pass,alert,alert,alert,alert\n"
                    "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                    ",e0febb6523ebd407ef16999cfafafe6b034914885784b5f574ce870c9ffb3a5"
                    "5,2026-12-07T12:00:34+00:00,4,2c528a61bc4c81534effb28cf97aa34a12"
                    "a7c12c208b0f6b918b5381c826d206,1,38c66b4c32273b1e31bde099df5ed82"
                    "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                    "523057a879,healthy,alert,6,cumulative_missing_pay_drift_pp,,pass"
                    ",pass,pass,pass,pass,alert\n"
                ),
            },
            "replay_overrides": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 11992,
                    "sha256": "5da5f605f4c9c04103ef5eba46fac1e531725c368a74e7a667803f523b8a16bf",
                },
            },
            "trends": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 6951,
                    "sha256": "056a0bfaa34e7d05f60ccfc6e9c35c8488ae1987917283df1b7e98456b90179a",
                },
            },
            "trends_csv": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "c32e19a0a44974394a503e2d9d5b41a68bf50b6583b88ce3a4cfc4ee5a5c6bca"
                    ",2026-12-07T12:00:20+00:00,1,58d93e764cd396168bf8c8cdaa86893cbdc"
                    "8112df39d4733150984d6e8a04f5f,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.0016666666666666668,keep,\n"
                    "b1a354f46b09957ef7a746e6b2d3a0308ab21762108e99ae8812ec14a9fca657"
                    ",2026-12-07T12:00:22+00:00,1,58d93e764cd396168bf8c8cdaa86893cbdc"
                    "8112df39d4733150984d6e8a04f5f,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.0022222222222222222,keep,\n"
                    "e89f8ee22b04d15474b10e921a98917b3af68a352a3ea5fb45420c5b00068b35"
                    ",2026-12-07T12:00:25+00:00,2,d3ed6265d890672df57c58d5e9e24b3f82e"
                    "a5eac4f9b67417582f78c15415004,1,40bdc12af0786ef60b83a5c176d17f0c"
                    "6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aa"
                    "ef96cb520,unhealthy,missing_pay_rate,28.571428571428573,11,0.003"
                    "0555555555555557,review_rollback,1\n"
                    "d30337f47ee6aeab4a4ecdb379d88332665496fb55b9864594d70aac16a99396"
                    ",2026-12-07T12:00:29+00:00,3,8f711903a9fffe2a32236137d48e50a47e1"
                    "a0c1aaa9af5a149ccd5b203b28361,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.004"
                    "166666666666667,review_rollback,1\n"
                    "acc0c83c6b8db7a9092f806939ffe84a4e2a323f30f4adc15ea75dc7d21e53f6"
                    ",2026-12-07T12:00:31+00:00,3,8f711903a9fffe2a32236137d48e50a47e1"
                    "a0c1aaa9af5a149ccd5b203b28361,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.004"
                    "722222222222222,review_rollback,1\n"
                    "e0febb6523ebd407ef16999cfafafe6b034914885784b5f574ce870c9ffb3a55"
                    ",2026-12-07T12:00:34+00:00,4,2c528a61bc4c81534effb28cf97aa34a12a"
                    "7c12c208b0f6b918b5381c826d206,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.005555555555555556,keep,\n"
                ),
            },
            "trends_generation_3": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "total_records": 6,\n'
                    '  "summary": {\n'
                    '    "assessments": 1,\n'
                    '    "generations": 1,\n'
                    '    "healthy_assessments": 0,\n'
                    '    "unhealthy_assessments": 1,\n'
                    '    "healthy_to_unhealthy": 0,\n'
                    '    "unhealthy_to_healthy": 0,\n'
                    '    "rollback_reviews": 1,\n'
                    '    "first_checked_at_utc": "2026-12-07T12:00:31+00:00",\n'
                    '    "last_checked_at_utc": "2026-12-07T12:00:31+00:00",\n'
                    '    "missing_pay_change_pp": 0.0\n'
                    "  },\n"
                    '  "by_generation": [\n'
                    "    {\n"
                    '      "generation": 3,\n'
                    '      "vintage": {\n'
                    '        "model_version": 1,\n'
                    '        "registry_commit": '
                    '"e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '        "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "      },\n"
                    '      "assessments": 1,\n'
                    '      "unhealthy_assessments": 1,\n'
                    '      "first_checked_at_utc": "2026-12-07T12:00:31+00:00",\n'
                    '      "last_checked_at_utc": "2026-12-07T12:00:31+00:00",\n'
                    '      "latest_status": "unhealthy",\n'
                    '      "missing_pay_change_pp": 0.0\n'
                    "    }\n"
                    "  ],\n"
                    '  "samples": [\n'
                    "    {\n"
                    '      "record_sha256": '
                    '"acc0c83c6b8db7a9092f806939ffe84a4e2a323f30f4adc15ea75dc7d21e53f6",\n'
                    '      "checked_at_utc": "2026-12-07T12:00:31+00:00",\n'
                    '      "generation": 3,\n'
                    '      "event_sha256": '
                    '"8f711903a9fffe2a32236137d48e50a47e1a0c1aaa9af5a149ccd5b203b28361",\n'
                    '      "vintage": {\n'
                    '        "model_version": 1,\n'
                    '        "registry_commit": '
                    '"e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '        "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "      },\n"
                    '      "status": "unhealthy",\n'
                    '      "failed_checks": [\n'
                    '        "missing_pay_rate"\n'
                    "      ],\n"
                    '      "missing_pay_percent": 42.857142857142854,\n'
                    '      "source_age_days": 11,\n'
                    '      "refresh_age_hours": 0.004722222222222222,\n'
                    '      "advice": "review_rollback",\n'
                    '      "rollback_to_generation": 1\n'
                    "    }\n"
                    "  ]\n"
                    "}\n"
                ),
            },
            "validate_gate": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "gate": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "candidate-rollout-review",\n'
                    '    "min_evaluated": 10,\n'
                    '    "max_alert_added": 3,\n'
                    '    "max_became_unavailable": 0,\n'
                    '    "max_alert_to_unavailable": 0,\n'
                    '    "max_status_changed": 5\n'
                    "  },\n"
                    '  "gate_sha256": "b3ef0e56ca908eda330cda09b1623d89b29b090746411f'
                    'd631c9113b0b45aaa4"\n'
                    "}\n"
                ),
            },
            "validate_policy": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": 36,\n'
                    '    "alert_after_unhealthy": 3,\n'
                    '    "max_unhealthy_share_percent": 50,\n'
                    '    "max_missing_pay_increase_pp": 3,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 8\n'
                    "  },\n"
                    '  "policy_sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894'
                    '116fd49f1da1fa7bca5b"\n'
                    "}\n"
                ),
            },
        },
        "records": {
            "acc0c83c6b8db7a9092f806939ffe84a4e2a323f30f4adc15ea75dc7d21e53f6.json": (
                "acc0c83c6b8db7a9092f806939ffe84a4e2a323f30f4adc15ea75dc7d21e53f6"
            ),
            "b1a354f46b09957ef7a746e6b2d3a0308ab21762108e99ae8812ec14a9fca657.json": (
                "b1a354f46b09957ef7a746e6b2d3a0308ab21762108e99ae8812ec14a9fca657"
            ),
            "c32e19a0a44974394a503e2d9d5b41a68bf50b6583b88ce3a4cfc4ee5a5c6bca.json": (
                "c32e19a0a44974394a503e2d9d5b41a68bf50b6583b88ce3a4cfc4ee5a5c6bca"
            ),
            "d30337f47ee6aeab4a4ecdb379d88332665496fb55b9864594d70aac16a99396.json": (
                "d30337f47ee6aeab4a4ecdb379d88332665496fb55b9864594d70aac16a99396"
            ),
            "e0febb6523ebd407ef16999cfafafe6b034914885784b5f574ce870c9ffb3a55.json": (
                "e0febb6523ebd407ef16999cfafafe6b034914885784b5f574ce870c9ffb3a55"
            ),
            "e89f8ee22b04d15474b10e921a98917b3af68a352a3ea5fb45420c5b00068b35.json": (
                "e89f8ee22b04d15474b10e921a98917b3af68a352a3ea5fb45420c5b00068b35"
            ),
        },
        "refusals": {
            "activate_unknown_vintage": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: candidate release "
                    "comparison cannot be trusted"
                ),
                "stdout": "",
            },
            "alerts_bad_override": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: last must be an "
                    "integer from 1 to 1000"
                ),
                "stdout": "",
            },
            "alerts_bad_policy": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: unknown alert policy "
                    "fields: max_missing_rate"
                ),
                "stdout": "",
            },
            "alerts_missing_policy": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: cannot read alert "
                    "policy file: <scratch>/configs/missing.json"
                ),
                "stdout": "",
            },
            "alerts_textfile_json": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: --textfile requires "
                    "--format prometheus"
                ),
                "stdout": "",
            },
            "alerts_textfile_missing_parent": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: cannot inspect metrics output path"
                ),
                "stdout": "",
            },
            "apply_blank_reason": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: reason must contain 1 "
                    "to 500 nonblank characters"
                ),
                "stdout": "",
            },
            "assess_textfile_json": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: --textfile requires "
                    "--format prometheus"
                ),
                "stdout": "",
            },
            "assess_textfile_suffix": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: metrics output must "
                    "be a named .prom file"
                ),
                "stdout": "",
            },
            "assess_threshold": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: "
                    "max_missing_pay_percent cannot exceed 100.0"
                ),
                "stdout": "",
            },
            "compare_bad_gate": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: configure a maximum "
                    "budget or min_evaluated above 1"
                ),
                "stdout": "",
            },
            "compare_bad_limit": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: replay_last must be "
                    "an integer from 1 to 1000"
                ),
                "stdout": "",
            },
            "preview_blank_reason": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "promote",\n'
                    '  "expected_generation": 4,\n'
                    '  "baseline": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '    "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": false,\n'
                    '  "comparison": {\n'
                    '    "baseline": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "candidate": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '      "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "    },\n"
                    '    "status": "pass",\n'
                    '    "counts": {\n'
                    '      "baseline_rows": 7,\n'
                    '      "candidate_rows": 7,\n'
                    '      "added": 0,\n'
                    '      "removed": 0,\n'
                    '      "revised": 1,\n'
                    '      "unchanged": 6,\n'
                    '      "newly_missing_pay": 1,\n'
                    '      "newly_reported_pay": 0,\n'
                    '      "numeric_pay_revisions": 0,\n'
                    '      "max_absolute_pay_revision_gbp": 0.0,\n'
                    '      "baseline_missing_pay_percent": 14.285714285714286,\n'
                    '      "candidate_missing_pay_percent": 28.571428571428573,\n'
                    '      "missing_pay_increase_pp": 14.285714285714286\n'
                    "    },\n"
                    '    "changed_fields": {\n'
                    '      "area_name": 0,\n'
                    '      "geography": 0,\n'
                    '      "pay_year": 0,\n'
                    '      "weekly_pay_gbp": 1,\n'
                    '      "lci_95_gbp": 1,\n'
                    '      "uci_95_gbp": 1,\n'
                    '      "status_code": 1,\n'
                    '      "notes": 0\n'
                    "    },\n"
                    '    "policy_checks": [\n'
                    "      {\n"
                    '        "name": "added_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0,\n'
                    '        "maximum": 0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "removed_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0,\n'
                    '        "maximum": 0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "revised_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "maximum": 1\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "newly_missing_pay_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "maximum": 1\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_increase_pp",\n'
                    '        "state": "pass",\n'
                    '        "observed": 14.285714285714286,\n'
                    '        "maximum": 15.0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "absolute_pay_revision_gbp",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0.0,\n'
                    '        "maximum": 0.0\n'
                    "      }\n"
                    "    ],\n"
                    '    "examples": {\n'
                    '      "added": [],\n'
                    '      "removed": [],\n'
                    '      "revised": [\n'
                    "        {\n"
                    '          "area_code": "A001",\n'
                    '          "reference_date": "2022-04-01",\n'
                    '          "change_type": "revised",\n'
                    '          "changed_fields": [\n'
                    '            "weekly_pay_gbp",\n'
                    '            "lci_95_gbp",\n'
                    '            "uci_95_gbp",\n'
                    '            "status_code"\n'
                    "          ],\n"
                    '          "baseline": {\n'
                    '            "area_name": "Area A",\n'
                    '            "geography": "Local Authority District",\n'
                    '            "pay_year": 2022,\n'
                    '            "weekly_pay_gbp": 100.0,\n'
                    '            "lci_95_gbp": 90.0,\n'
                    '            "uci_95_gbp": 110.0,\n'
                    '            "status_code": null,\n'
                    '            "notes": null\n'
                    "          },\n"
                    '          "candidate": {\n'
                    '            "area_name": "Area A",\n'
                    '            "geography": "Local Authority District",\n'
                    '            "pay_year": 2022,\n'
                    '            "weekly_pay_gbp": null,\n'
                    '            "lci_95_gbp": null,\n'
                    '            "uci_95_gbp": null,\n'
                    '            "status_code": "x",\n'
                    '            "notes": null\n'
                    "          }\n"
                    "        }\n"
                    "      ]\n"
                    "    }\n"
                    "  }\n"
                    "}\n"
                ),
            },
            "replay_bad_limit": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: replay_last must be "
                    "an integer from 1 to 1000"
                ),
                "stdout": "",
            },
            "replay_bad_override": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: "
                    "max_unhealthy_share_percent cannot exceed 100"
                ),
                "stdout": "",
            },
            "rollback_unknown_generation": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: rollback must target "
                    "an earlier positive generation"
                ),
                "stdout": "",
            },
            "trends_generation": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: generation filter "
                    "must be a positive integer"
                ),
                "stdout": "",
            },
            "trends_last": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: last must be an "
                    "integer from 1 to 1000"
                ),
                "stdout": "",
            },
            "validate_bad_gate": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: configure a maximum "
                    "budget or min_evaluated above 1"
                ),
                "stdout": "",
            },
            "validate_bad_policy": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: unknown alert policy "
                    "fields: max_missing_rate"
                ),
                "stdout": "",
            },
            "validate_missing_policy": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: cannot read alert "
                    "policy file: <scratch>/configs/missing.json"
                ),
                "stdout": "",
            },
            "validate_without_release": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "policy": {\n'
                    '    "schema_version": 1,\n'
                    '    "name": "ons-pay-quality-example",\n'
                    '    "last": 50,\n'
                    '    "max_assessment_age_hours": 36,\n'
                    '    "alert_after_unhealthy": 3,\n'
                    '    "max_unhealthy_share_percent": 50,\n'
                    '    "max_missing_pay_increase_pp": 3,\n'
                    '    "max_cumulative_missing_pay_drift_pp": 8\n'
                    "  },\n"
                    '  "policy_sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894'
                    '116fd49f1da1fa7bca5b"\n'
                    "}\n"
                ),
            },
        },
        "second": {
            "apply": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "promote",\n'
                    '  "expected_generation": 1,\n'
                    '  "baseline": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '    "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": true,\n'
                    '  "comparison": {\n'
                    '    "baseline": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "candidate": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '      "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "    },\n"
                    '    "status": "pass",\n'
                    '    "counts": {\n'
                    '      "baseline_rows": 7,\n'
                    '      "candidate_rows": 7,\n'
                    '      "added": 0,\n'
                    '      "removed": 0,\n'
                    '      "revised": 1,\n'
                    '      "unchanged": 6,\n'
                    '      "newly_missing_pay": 1,\n'
                    '      "newly_reported_pay": 0,\n'
                    '      "numeric_pay_revisions": 0,\n'
                    '      "max_absolute_pay_revision_gbp": 0.0,\n'
                    '      "baseline_missing_pay_percent": 14.285714285714286,\n'
                    '      "candidate_missing_pay_percent": 28.571428571428573,\n'
                    '      "missing_pay_increase_pp": 14.285714285714286\n'
                    "    },\n"
                    '    "changed_fields": {\n'
                    '      "area_name": 0,\n'
                    '      "geography": 0,\n'
                    '      "pay_year": 0,\n'
                    '      "weekly_pay_gbp": 1,\n'
                    '      "lci_95_gbp": 1,\n'
                    '      "uci_95_gbp": 1,\n'
                    '      "status_code": 1,\n'
                    '      "notes": 0\n'
                    "    },\n"
                    '    "policy_checks": [\n'
                    "      {\n"
                    '        "name": "added_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0,\n'
                    '        "maximum": 0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "removed_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0,\n'
                    '        "maximum": 0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "revised_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "maximum": 1\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "newly_missing_pay_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "maximum": 1\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_increase_pp",\n'
                    '        "state": "pass",\n'
                    '        "observed": 14.285714285714286,\n'
                    '        "maximum": 15.0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "absolute_pay_revision_gbp",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0.0,\n'
                    '        "maximum": 0.0\n'
                    "      }\n"
                    "    ],\n"
                    '    "examples": {\n'
                    '      "added": [],\n'
                    '      "removed": [],\n'
                    '      "revised": [\n'
                    "        {\n"
                    '          "area_code": "A001",\n'
                    '          "reference_date": "2022-04-01",\n'
                    '          "change_type": "revised",\n'
                    '          "changed_fields": [\n'
                    '            "weekly_pay_gbp",\n'
                    '            "lci_95_gbp",\n'
                    '            "uci_95_gbp",\n'
                    '            "status_code"\n'
                    "          ],\n"
                    '          "baseline": {\n'
                    '            "area_name": "Area A",\n'
                    '            "geography": "Local Authority District",\n'
                    '            "pay_year": 2022,\n'
                    '            "weekly_pay_gbp": 100.0,\n'
                    '            "lci_95_gbp": 90.0,\n'
                    '            "uci_95_gbp": 110.0,\n'
                    '            "status_code": null,\n'
                    '            "notes": null\n'
                    "          },\n"
                    '          "candidate": {\n'
                    '            "area_name": "Area A",\n'
                    '            "geography": "Local Authority District",\n'
                    '            "pay_year": 2022,\n'
                    '            "weekly_pay_gbp": null,\n'
                    '            "lci_95_gbp": null,\n'
                    '            "uci_95_gbp": null,\n'
                    '            "status_code": "x",\n'
                    '            "notes": null\n'
                    "          }\n"
                    "        }\n"
                    "      ]\n"
                    "    }\n"
                    "  }\n"
                    "}\n"
                ),
            },
            "assess_recorded": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "generation": 2,\n'
                    '  "event_sha256": "d3ed6265d890672df57c58d5e9e24b3f82ea5eac4f9b6'
                    '7417582f78c15415004",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '    "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "  },\n"
                    '  "active_monitor": {\n'
                    '    "checked_at_utc": "2026-12-07T12:00:25+00:00",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '      "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "    },\n"
                    '    "status": "unhealthy",\n'
                    '    "checks": [\n'
                    "      {\n"
                    '        "name": "curation_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Pinned receipts/hashes match"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "table_contract",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Silver/Gold row, schema, and lineage checks '
                    'passed"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "source_freshness",\n'
                    '        "state": "pass",\n'
                    '        "observed": 11,\n'
                    '        "threshold": 30,\n'
                    '        "detail": "Source retrieval age within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_rate",\n'
                    '        "state": "fail",\n'
                    '        "observed": 28.571428571428573,\n'
                    '        "threshold": 20.0,\n'
                    '        "detail": "Missing pay share breached SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_audit_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": null,\n'
                    '        "detail": "Refresh audit log passed schema/identity checks"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "last_batch",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Latest refresh batch succeeded"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "vintage_refresh_success",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Selected vintage has a successful refresh audit"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_recency",\n'
                    '        "state": "skipped",\n'
                    '        "observed": 0.0030555555555555557,\n'
                    '        "threshold": null,\n'
                    '        "detail": "No refresh-age SLA configured"\n'
                    "      }\n"
                    "    ],\n"
                    '    "metrics": {\n'
                    '      "curation_integrity": 1,\n'
                    '      "table_integrity": 1,\n'
                    '      "source_age_days": 11,\n'
                    '      "source_rows": 7,\n'
                    '      "rows_without_pay": 2,\n'
                    '      "missing_pay_percent": 28.571428571428573,\n'
                    '      "geography_year_rows": 5,\n'
                    '      "local_authority_yoy_rows": 6,\n'
                    '      "refresh_audit_integrity": 1,\n'
                    '      "last_batch_success": 1,\n'
                    '      "last_vintage_refresh_age_hours": 0.0030555555555555557\n'
                    "    },\n"
                    '    "latest_batch_run_id": "00000000000000000000000000000001",\n'
                    '    "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000001"\n'
                    "  },\n"
                    '  "failed_checks": [\n'
                    '    "missing_pay_rate"\n'
                    "  ],\n"
                    '  "advice": {\n'
                    '    "action": "review_rollback",\n'
                    '    "reason": "An earlier activated pin passes the same health '
                    "checks and the read-only rollback preflight. Review before any "
                    'manual apply.",\n'
                    '    "to_generation": 1,\n'
                    '    "target": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "reviewed_candidates": [\n'
                    "      {\n"
                    '        "generation": 1,\n'
                    '        "vintage": {\n'
                    '          "model_version": 1,\n'
                    '          "registry_commit": '
                    '"38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '          "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "        },\n"
                    '        "status": "healthy",\n'
                    '        "failed_checks": []\n'
                    "      }\n"
                    "    ]\n"
                    "  },\n"
                    '  "record_sha256": "e89f8ee22b04d15474b10e921a98917b3af68a352a3e'
                    'a5fb45420c5b00068b35"\n'
                    "}\n"
                ),
            },
            "assess_textfile": {
                "status": 1,
                "stderr": "",
                "stdout": {
                    "characters": 6467,
                    "sha256": "1dc383d45353dc900e3b17b82301d389ccbe9651d8a900093401083dcdd70ac9",
                },
            },
            "assess_textfile_content": {
                "characters": 6467,
                "sha256": "1dc383d45353dc900e3b17b82301d389ccbe9651d8a900093401083dcdd70ac9",
            },
            "preview_strict": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: promotion requires "
                    "all six explicit comparison limits"
                ),
                "stdout": "",
            },
            "preview_without_limits": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: promotion requires "
                    "all six explicit comparison limits"
                ),
                "stdout": "",
            },
            "stale_generation": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: stale expected release generation"
                ),
                "stdout": "",
            },
        },
        "third": {
            "apply": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "promote",\n'
                    '  "expected_generation": 2,\n'
                    '  "baseline": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '    "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "  },\n"
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '    "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": true,\n'
                    '  "comparison": {\n'
                    '    "baseline": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '      "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "    },\n"
                    '    "candidate": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '      "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "    },\n"
                    '    "status": "pass",\n'
                    '    "counts": {\n'
                    '      "baseline_rows": 7,\n'
                    '      "candidate_rows": 7,\n'
                    '      "added": 0,\n'
                    '      "removed": 0,\n'
                    '      "revised": 1,\n'
                    '      "unchanged": 6,\n'
                    '      "newly_missing_pay": 1,\n'
                    '      "newly_reported_pay": 0,\n'
                    '      "numeric_pay_revisions": 0,\n'
                    '      "max_absolute_pay_revision_gbp": 0.0,\n'
                    '      "baseline_missing_pay_percent": 28.571428571428573,\n'
                    '      "candidate_missing_pay_percent": 42.857142857142854,\n'
                    '      "missing_pay_increase_pp": 14.285714285714281\n'
                    "    },\n"
                    '    "changed_fields": {\n'
                    '      "area_name": 0,\n'
                    '      "geography": 0,\n'
                    '      "pay_year": 0,\n'
                    '      "weekly_pay_gbp": 1,\n'
                    '      "lci_95_gbp": 0,\n'
                    '      "uci_95_gbp": 0,\n'
                    '      "status_code": 1,\n'
                    '      "notes": 0\n'
                    "    },\n"
                    '    "policy_checks": [\n'
                    "      {\n"
                    '        "name": "added_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0,\n'
                    '        "maximum": 0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "removed_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0,\n'
                    '        "maximum": 0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "revised_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "maximum": 1\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "newly_missing_pay_rows",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "maximum": 1\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_increase_pp",\n'
                    '        "state": "pass",\n'
                    '        "observed": 14.285714285714281,\n'
                    '        "maximum": 15.0\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "absolute_pay_revision_gbp",\n'
                    '        "state": "pass",\n'
                    '        "observed": 0.0,\n'
                    '        "maximum": 0.0\n'
                    "      }\n"
                    "    ],\n"
                    '    "examples": {\n'
                    '      "added": [],\n'
                    '      "removed": [],\n'
                    '      "revised": [\n'
                    "        {\n"
                    '          "area_code": "B001",\n'
                    '          "reference_date": "2022-04-01",\n'
                    '          "change_type": "revised",\n'
                    '          "changed_fields": [\n'
                    '            "weekly_pay_gbp",\n'
                    '            "status_code"\n'
                    "          ],\n"
                    '          "baseline": {\n'
                    '            "area_name": "Area B",\n'
                    '            "geography": "Local Authority District",\n'
                    '            "pay_year": 2022,\n'
                    '            "weekly_pay_gbp": 200.0,\n'
                    '            "lci_95_gbp": null,\n'
                    '            "uci_95_gbp": null,\n'
                    '            "status_code": null,\n'
                    '            "notes": null\n'
                    "          },\n"
                    '          "candidate": {\n'
                    '            "area_name": "Area B",\n'
                    '            "geography": "Local Authority District",\n'
                    '            "pay_year": 2022,\n'
                    '            "weekly_pay_gbp": null,\n'
                    '            "lci_95_gbp": null,\n'
                    '            "uci_95_gbp": null,\n'
                    '            "status_code": "x",\n'
                    '            "notes": null\n'
                    "          }\n"
                    "        }\n"
                    "      ]\n"
                    "    }\n"
                    "  }\n"
                    "}\n"
                ),
            },
            "assess_after_rollback_recorded": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "generation": 4,\n'
                    '  "event_sha256": "2c528a61bc4c81534effb28cf97aa34a12a7c12c208b0'
                    'f6b918b5381c826d206",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "active_monitor": {\n'
                    '    "checked_at_utc": "2026-12-07T12:00:34+00:00",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "status": "healthy",\n'
                    '    "checks": [\n'
                    "      {\n"
                    '        "name": "curation_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Pinned receipts/hashes match"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "table_contract",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Silver/Gold row, schema, and lineage checks '
                    'passed"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "source_freshness",\n'
                    '        "state": "pass",\n'
                    '        "observed": 11,\n'
                    '        "threshold": 30,\n'
                    '        "detail": "Source retrieval age within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_rate",\n'
                    '        "state": "pass",\n'
                    '        "observed": 14.285714285714286,\n'
                    '        "threshold": 20.0,\n'
                    '        "detail": "Missing pay share within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_audit_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": null,\n'
                    '        "detail": "Refresh audit log passed schema/identity checks"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "last_batch",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Latest refresh batch succeeded"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "vintage_refresh_success",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Selected vintage has a successful refresh audit"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_recency",\n'
                    '        "state": "skipped",\n'
                    '        "observed": 0.005555555555555556,\n'
                    '        "threshold": null,\n'
                    '        "detail": "No refresh-age SLA configured"\n'
                    "      }\n"
                    "    ],\n"
                    '    "metrics": {\n'
                    '      "curation_integrity": 1,\n'
                    '      "table_integrity": 1,\n'
                    '      "source_age_days": 11,\n'
                    '      "source_rows": 7,\n'
                    '      "rows_without_pay": 1,\n'
                    '      "missing_pay_percent": 14.285714285714286,\n'
                    '      "geography_year_rows": 5,\n'
                    '      "local_authority_yoy_rows": 6,\n'
                    '      "refresh_audit_integrity": 1,\n'
                    '      "last_batch_success": 1,\n'
                    '      "last_vintage_refresh_age_hours": 0.005555555555555556\n'
                    "    },\n"
                    '    "latest_batch_run_id": "00000000000000000000000000000001",\n'
                    '    "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000001"\n'
                    "  },\n"
                    '  "failed_checks": [],\n'
                    '  "advice": {\n'
                    '    "action": "keep",\n'
                    '    "reason": "Active release passes every configured check.",\n'
                    '    "to_generation": null,\n'
                    '    "target": null,\n'
                    '    "reviewed_candidates": []\n'
                    "  },\n"
                    '  "record_sha256": "e0febb6523ebd407ef16999cfafafe6b034914885784'
                    'b5f574ce870c9ffb3a55"\n'
                    "}\n"
                ),
            },
            "assess_recorded": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "generation": 3,\n'
                    '  "event_sha256": "8f711903a9fffe2a32236137d48e50a47e1a0c1aaa9af'
                    '5a149ccd5b203b28361",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '    "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "  },\n"
                    '  "active_monitor": {\n'
                    '    "checked_at_utc": "2026-12-07T12:00:29+00:00",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '      "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "    },\n"
                    '    "status": "unhealthy",\n'
                    '    "checks": [\n'
                    "      {\n"
                    '        "name": "curation_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Pinned receipts/hashes match"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "table_contract",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Silver/Gold row, schema, and lineage checks '
                    'passed"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "source_freshness",\n'
                    '        "state": "pass",\n'
                    '        "observed": 11,\n'
                    '        "threshold": 30,\n'
                    '        "detail": "Source retrieval age within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_rate",\n'
                    '        "state": "fail",\n'
                    '        "observed": 42.857142857142854,\n'
                    '        "threshold": 20.0,\n'
                    '        "detail": "Missing pay share breached SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_audit_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": null,\n'
                    '        "detail": "Refresh audit log passed schema/identity checks"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "last_batch",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Latest refresh batch succeeded"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "vintage_refresh_success",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Selected vintage has a successful refresh audit"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_recency",\n'
                    '        "state": "skipped",\n'
                    '        "observed": 0.004166666666666667,\n'
                    '        "threshold": null,\n'
                    '        "detail": "No refresh-age SLA configured"\n'
                    "      }\n"
                    "    ],\n"
                    '    "metrics": {\n'
                    '      "curation_integrity": 1,\n'
                    '      "table_integrity": 1,\n'
                    '      "source_age_days": 11,\n'
                    '      "source_rows": 7,\n'
                    '      "rows_without_pay": 3,\n'
                    '      "missing_pay_percent": 42.857142857142854,\n'
                    '      "geography_year_rows": 5,\n'
                    '      "local_authority_yoy_rows": 6,\n'
                    '      "refresh_audit_integrity": 1,\n'
                    '      "last_batch_success": 1,\n'
                    '      "last_vintage_refresh_age_hours": 0.004166666666666667\n'
                    "    },\n"
                    '    "latest_batch_run_id": "00000000000000000000000000000001",\n'
                    '    "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000001"\n'
                    "  },\n"
                    '  "failed_checks": [\n'
                    '    "missing_pay_rate"\n'
                    "  ],\n"
                    '  "advice": {\n'
                    '    "action": "review_rollback",\n'
                    '    "reason": "An earlier activated pin passes the same health '
                    "checks and the read-only rollback preflight. Review before any "
                    'manual apply.",\n'
                    '    "to_generation": 1,\n'
                    '    "target": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "reviewed_candidates": [\n'
                    "      {\n"
                    '        "generation": 2,\n'
                    '        "vintage": {\n'
                    '          "model_version": 1,\n'
                    '          "registry_commit": '
                    '"40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '          "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "        },\n"
                    '        "status": "unhealthy",\n'
                    '        "failed_checks": [\n'
                    '          "missing_pay_rate"\n'
                    "        ]\n"
                    "      },\n"
                    "      {\n"
                    '        "generation": 1,\n'
                    '        "vintage": {\n'
                    '          "model_version": 1,\n'
                    '          "registry_commit": '
                    '"38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '          "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "        },\n"
                    '        "status": "healthy",\n'
                    '        "failed_checks": []\n'
                    "      }\n"
                    "    ]\n"
                    "  },\n"
                    '  "record_sha256": "d30337f47ee6aeab4a4ecdb379d88332665496fb55b9'
                    '864594d70aac16a99396"\n'
                    "}\n"
                ),
            },
            "assess_recorded_again": {
                "status": 1,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "generation": 3,\n'
                    '  "event_sha256": "8f711903a9fffe2a32236137d48e50a47e1a0c1aaa9af'
                    '5a149ccd5b203b28361",\n'
                    '  "vintage": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '    "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "  },\n"
                    '  "active_monitor": {\n'
                    '    "checked_at_utc": "2026-12-07T12:00:31+00:00",\n'
                    '    "vintage": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '      "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "    },\n"
                    '    "status": "unhealthy",\n'
                    '    "checks": [\n'
                    "      {\n"
                    '        "name": "curation_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Pinned receipts/hashes match"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "table_contract",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Silver/Gold row, schema, and lineage checks '
                    'passed"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "source_freshness",\n'
                    '        "state": "pass",\n'
                    '        "observed": 11,\n'
                    '        "threshold": 30,\n'
                    '        "detail": "Source retrieval age within SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "missing_pay_rate",\n'
                    '        "state": "fail",\n'
                    '        "observed": 42.857142857142854,\n'
                    '        "threshold": 20.0,\n'
                    '        "detail": "Missing pay share breached SLA"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_audit_integrity",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": null,\n'
                    '        "detail": "Refresh audit log passed schema/identity checks"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "last_batch",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Latest refresh batch succeeded"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "vintage_refresh_success",\n'
                    '        "state": "pass",\n'
                    '        "observed": 1,\n'
                    '        "threshold": 1,\n'
                    '        "detail": "Selected vintage has a successful refresh audit"\n'
                    "      },\n"
                    "      {\n"
                    '        "name": "refresh_recency",\n'
                    '        "state": "skipped",\n'
                    '        "observed": 0.004722222222222222,\n'
                    '        "threshold": null,\n'
                    '        "detail": "No refresh-age SLA configured"\n'
                    "      }\n"
                    "    ],\n"
                    '    "metrics": {\n'
                    '      "curation_integrity": 1,\n'
                    '      "table_integrity": 1,\n'
                    '      "source_age_days": 11,\n'
                    '      "source_rows": 7,\n'
                    '      "rows_without_pay": 3,\n'
                    '      "missing_pay_percent": 42.857142857142854,\n'
                    '      "geography_year_rows": 5,\n'
                    '      "local_authority_yoy_rows": 6,\n'
                    '      "refresh_audit_integrity": 1,\n'
                    '      "last_batch_success": 1,\n'
                    '      "last_vintage_refresh_age_hours": 0.004722222222222222\n'
                    "    },\n"
                    '    "latest_batch_run_id": "00000000000000000000000000000001",\n'
                    '    "latest_vintage_success_run_id": '
                    '"00000000000000000000000000000001"\n'
                    "  },\n"
                    '  "failed_checks": [\n'
                    '    "missing_pay_rate"\n'
                    "  ],\n"
                    '  "advice": {\n'
                    '    "action": "review_rollback",\n'
                    '    "reason": "An earlier activated pin passes the same health '
                    "checks and the read-only rollback preflight. Review before any "
                    'manual apply.",\n'
                    '    "to_generation": 1,\n'
                    '    "target": {\n'
                    '      "model_version": 1,\n'
                    '      "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '      "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "    },\n"
                    '    "reviewed_candidates": [\n'
                    "      {\n"
                    '        "generation": 2,\n'
                    '        "vintage": {\n'
                    '          "model_version": 1,\n'
                    '          "registry_commit": '
                    '"40bdc12af0786ef60b83a5c176d17f0c6004eddd",\n'
                    '          "source_sha256": '
                    '"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"\n'
                    "        },\n"
                    '        "status": "unhealthy",\n'
                    '        "failed_checks": [\n'
                    '          "missing_pay_rate"\n'
                    "        ]\n"
                    "      },\n"
                    "      {\n"
                    '        "generation": 1,\n'
                    '        "vintage": {\n'
                    '          "model_version": 1,\n'
                    '          "registry_commit": '
                    '"38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '          "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "        },\n"
                    '        "status": "healthy",\n'
                    '        "failed_checks": []\n'
                    "      }\n"
                    "    ]\n"
                    "  },\n"
                    '  "record_sha256": "acc0c83c6b8db7a9092f806939ffe84a4e2a323f30f4'
                    'adc15ea75dc7d21e53f6"\n'
                    "}\n"
                ),
            },
            "rollback_apply": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "rollback",\n'
                    '  "expected_generation": 3,\n'
                    '  "baseline": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '    "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "  },\n"
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": true,\n'
                    '  "comparison": null\n'
                    "}\n"
                ),
            },
            "rollback_preview": {
                "status": 0,
                "stderr": "",
                "stdout": (
                    "{\n"
                    '  "action": "rollback",\n'
                    '  "expected_generation": 3,\n'
                    '  "baseline": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "e07ee6e594cc0141959e144a514a783b73b3b018",\n'
                    '    "source_sha256": '
                    '"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"\n'
                    "  },\n"
                    '  "candidate": {\n'
                    '    "model_version": 1,\n'
                    '    "registry_commit": "38c66b4c32273b1e31bde099df5ed828085b084e",\n'
                    '    "source_sha256": '
                    '"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"\n'
                    "  },\n"
                    '  "eligible": true,\n'
                    '  "applied": false,\n'
                    '  "comparison": null\n'
                    "}\n"
                ),
            },
            "rollback_to_current": {
                "status": 2,
                "stderr": (
                    "data-platform-lab ons-pay-release: error: rollback must target "
                    "an earlier positive generation"
                ),
                "stdout": "",
            },
            "status": {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "characters": 10189,
                    "sha256": "dcf15ab61beea2a3746a0ba0047c3884dd5627798de7fc50afcf09569b31a625",
                },
            },
        },
    },
    "comparison": {
        "baseline_sensitive": {
            "csv": {
                "characters": 4938,
                "sha256": "9162fd06477a5b1a5c12f90198fc3b2155cec08d7c51622f600e91d67922eb30",
            },
            "gates": {
                "evidence_only": (
                    '{"gate":{"schema_version":1,"name":"evidence-only","min_evaluate'
                    'd":8,"max_alert_added":null,"max_became_unavailable":null,"max_a'
                    'lert_to_unavailable":null,"max_status_changed":null},"gate_sha25'
                    '6":"ac98ac9412224ee78db4b42bef13cd42ef41dbec6f46cc7bdc7630716131'
                    '76b6","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":8,"status":"fail"}]}'
                ),
                "example": (
                    '{"gate":{"schema_version":1,"name":"candidate-rollout-review","m'
                    'in_evaluated":10,"max_alert_added":3,"max_became_unavailable":0,'
                    '"max_alert_to_unavailable":0,"max_status_changed":5},"gate_sha25'
                    '6":"b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45'
                    'aaa4","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":10,"status":"fail"},{"metric":"'
                    'alert_added","operator":"at_most","observed":4,"limit":3,"status'
                    '":"fail"},{"metric":"became_unavailable","operator":"at_most","o'
                    'bserved":0,"limit":0,"status":"pass"},{"metric":"alert_to_unavai'
                    'lable","operator":"at_most","observed":0,"limit":0,"status":"pas'
                    's"},{"metric":"status_changed","operator":"at_most","observed":4'
                    ',"limit":5,"status":"pass"}]}'
                ),
                "no_added_alerts": (
                    '{"gate":{"schema_version":1,"name":"no-added-alerts","min_evalua'
                    'ted":1,"max_alert_added":0,"max_became_unavailable":null,"max_al'
                    'ert_to_unavailable":null,"max_status_changed":null},"gate_sha256'
                    '":"ef2d0dff427221fbcc758df245a9013d38dbc91176d27349baebbefdbb45f'
                    'a7b","status":"fail","checks":[{"metric":"evaluated","operator":'
                    '"at_least","observed":7,"limit":1,"status":"pass"},{"metric":"al'
                    'ert_added","operator":"at_most","observed":4,"limit":0,"status":'
                    '"fail"}]}'
                ),
                "review_rules": (
                    '{"gate":{"schema_version":1,"name":"review-rules","min_evaluated'
                    '":4,"max_alert_added":3,"max_became_unavailable":0,"max_alert_to'
                    '_unavailable":0,"max_status_changed":3},"gate_sha256":"57907b693'
                    'fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca","status'
                    '":"fail","checks":[{"metric":"evaluated","operator":"at_least","'
                    'observed":7,"limit":4,"status":"pass"},{"metric":"alert_added","'
                    'operator":"at_most","observed":4,"limit":3,"status":"fail"},{"me'
                    'tric":"became_unavailable","operator":"at_most","observed":0,"li'
                    'mit":0,"status":"pass"},{"metric":"alert_to_unavailable","operat'
                    'or":"at_most","observed":0,"limit":0,"status":"pass"},{"metric":'
                    '"status_changed","operator":"at_most","observed":4,"limit":3,"st'
                    'atus":"fail"}]}'
                ),
            },
            "json": {
                "characters": 27476,
                "sha256": "21520ec9374434a70dc767766f6c0ca2c5c54e0935ece35cbee73a121f0f8598",
            },
        },
        "default_window_1": {
            "csv": {
                "characters": 5049,
                "sha256": "f944d3f8ab1948efb4faea089114347e924f04402abef7d1724dd25b9a182206",
            },
            "gates": {
                "evidence_only": (
                    '{"gate":{"schema_version":1,"name":"evidence-only","min_evaluate'
                    'd":8,"max_alert_added":null,"max_became_unavailable":null,"max_a'
                    'lert_to_unavailable":null,"max_status_changed":null},"gate_sha25'
                    '6":"ac98ac9412224ee78db4b42bef13cd42ef41dbec6f46cc7bdc7630716131'
                    '76b6","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":8,"status":"fail"}]}'
                ),
                "example": (
                    '{"gate":{"schema_version":1,"name":"candidate-rollout-review","m'
                    'in_evaluated":10,"max_alert_added":3,"max_became_unavailable":0,'
                    '"max_alert_to_unavailable":0,"max_status_changed":5},"gate_sha25'
                    '6":"b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45'
                    'aaa4","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":10,"status":"fail"},{"metric":"'
                    'alert_added","operator":"at_most","observed":5,"limit":3,"status'
                    '":"fail"},{"metric":"became_unavailable","operator":"at_most","o'
                    'bserved":2,"limit":0,"status":"fail"},{"metric":"alert_to_unavai'
                    'lable","operator":"at_most","observed":0,"limit":0,"status":"pas'
                    's"},{"metric":"status_changed","operator":"at_most","observed":7'
                    ',"limit":5,"status":"fail"}]}'
                ),
                "no_added_alerts": (
                    '{"gate":{"schema_version":1,"name":"no-added-alerts","min_evalua'
                    'ted":1,"max_alert_added":0,"max_became_unavailable":null,"max_al'
                    'ert_to_unavailable":null,"max_status_changed":null},"gate_sha256'
                    '":"ef2d0dff427221fbcc758df245a9013d38dbc91176d27349baebbefdbb45f'
                    'a7b","status":"fail","checks":[{"metric":"evaluated","operator":'
                    '"at_least","observed":7,"limit":1,"status":"pass"},{"metric":"al'
                    'ert_added","operator":"at_most","observed":5,"limit":0,"status":'
                    '"fail"}]}'
                ),
                "review_rules": (
                    '{"gate":{"schema_version":1,"name":"review-rules","min_evaluated'
                    '":4,"max_alert_added":3,"max_became_unavailable":0,"max_alert_to'
                    '_unavailable":0,"max_status_changed":3},"gate_sha256":"57907b693'
                    'fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca","status'
                    '":"fail","checks":[{"metric":"evaluated","operator":"at_least","'
                    'observed":7,"limit":4,"status":"pass"},{"metric":"alert_added","'
                    'operator":"at_most","observed":5,"limit":3,"status":"fail"},{"me'
                    'tric":"became_unavailable","operator":"at_most","observed":2,"li'
                    'mit":0,"status":"fail"},{"metric":"alert_to_unavailable","operat'
                    'or":"at_most","observed":0,"limit":0,"status":"pass"},{"metric":'
                    '"status_changed","operator":"at_most","observed":7,"limit":3,"st'
                    'atus":"fail"}]}'
                ),
            },
            "json": {
                "characters": 26767,
                "sha256": "47d42a42e095df1f120a6451525dcb3c7817f25723ad12e72acbf332accf7240",
            },
        },
        "example_candidate": {
            "csv": {
                "characters": 5049,
                "sha256": "6564811ef2dbdf5fc5390ab16abab78f9f4e33e54cd9739cc6c6a6905fd9d904",
            },
            "gates": {
                "evidence_only": (
                    '{"gate":{"schema_version":1,"name":"evidence-only","min_evaluate'
                    'd":8,"max_alert_added":null,"max_became_unavailable":null,"max_a'
                    'lert_to_unavailable":null,"max_status_changed":null},"gate_sha25'
                    '6":"ac98ac9412224ee78db4b42bef13cd42ef41dbec6f46cc7bdc7630716131'
                    '76b6","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":8,"status":"fail"}]}'
                ),
                "example": (
                    '{"gate":{"schema_version":1,"name":"candidate-rollout-review","m'
                    'in_evaluated":10,"max_alert_added":3,"max_became_unavailable":0,'
                    '"max_alert_to_unavailable":0,"max_status_changed":5},"gate_sha25'
                    '6":"b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45'
                    'aaa4","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":10,"status":"fail"},{"metric":"'
                    'alert_added","operator":"at_most","observed":0,"limit":3,"status'
                    '":"pass"},{"metric":"became_unavailable","operator":"at_most","o'
                    'bserved":0,"limit":0,"status":"pass"},{"metric":"alert_to_unavai'
                    'lable","operator":"at_most","observed":0,"limit":0,"status":"pas'
                    's"},{"metric":"status_changed","operator":"at_most","observed":0'
                    ',"limit":5,"status":"pass"}]}'
                ),
                "no_added_alerts": (
                    '{"gate":{"schema_version":1,"name":"no-added-alerts","min_evalua'
                    'ted":1,"max_alert_added":0,"max_became_unavailable":null,"max_al'
                    'ert_to_unavailable":null,"max_status_changed":null},"gate_sha256'
                    '":"ef2d0dff427221fbcc758df245a9013d38dbc91176d27349baebbefdbb45f'
                    'a7b","status":"pass","checks":[{"metric":"evaluated","operator":'
                    '"at_least","observed":7,"limit":1,"status":"pass"},{"metric":"al'
                    'ert_added","operator":"at_most","observed":0,"limit":0,"status":'
                    '"pass"}]}'
                ),
                "review_rules": (
                    '{"gate":{"schema_version":1,"name":"review-rules","min_evaluated'
                    '":4,"max_alert_added":3,"max_became_unavailable":0,"max_alert_to'
                    '_unavailable":0,"max_status_changed":3},"gate_sha256":"57907b693'
                    'fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca","status'
                    '":"pass","checks":[{"metric":"evaluated","operator":"at_least","'
                    'observed":7,"limit":4,"status":"pass"},{"metric":"alert_added","'
                    'operator":"at_most","observed":0,"limit":3,"status":"pass"},{"me'
                    'tric":"became_unavailable","operator":"at_most","observed":0,"li'
                    'mit":0,"status":"pass"},{"metric":"alert_to_unavailable","operat'
                    'or":"at_most","observed":0,"limit":0,"status":"pass"},{"metric":'
                    '"status_changed","operator":"at_most","observed":0,"limit":3,"st'
                    'atus":"pass"}]}'
                ),
            },
            "json": {
                "characters": 30278,
                "sha256": "704c51ac851eae5727e7d802f899ea57b8542d212744ff7da262b5661861f330",
            },
        },
        "identical": {
            "csv": {
                "characters": 4194,
                "sha256": "0ece1af45392c0dad7e4f46ea137d7d7902b4913149f92ddfbbddd92f479246f",
            },
            "gates": {
                "evidence_only": (
                    '{"gate":{"schema_version":1,"name":"evidence-only","min_evaluate'
                    'd":8,"max_alert_added":null,"max_became_unavailable":null,"max_a'
                    'lert_to_unavailable":null,"max_status_changed":null},"gate_sha25'
                    '6":"ac98ac9412224ee78db4b42bef13cd42ef41dbec6f46cc7bdc7630716131'
                    '76b6","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":8,"status":"fail"}]}'
                ),
                "example": (
                    '{"gate":{"schema_version":1,"name":"candidate-rollout-review","m'
                    'in_evaluated":10,"max_alert_added":3,"max_became_unavailable":0,'
                    '"max_alert_to_unavailable":0,"max_status_changed":5},"gate_sha25'
                    '6":"b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45'
                    'aaa4","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":7,"limit":10,"status":"fail"},{"metric":"'
                    'alert_added","operator":"at_most","observed":0,"limit":3,"status'
                    '":"pass"},{"metric":"became_unavailable","operator":"at_most","o'
                    'bserved":0,"limit":0,"status":"pass"},{"metric":"alert_to_unavai'
                    'lable","operator":"at_most","observed":0,"limit":0,"status":"pas'
                    's"},{"metric":"status_changed","operator":"at_most","observed":0'
                    ',"limit":5,"status":"pass"}]}'
                ),
                "no_added_alerts": (
                    '{"gate":{"schema_version":1,"name":"no-added-alerts","min_evalua'
                    'ted":1,"max_alert_added":0,"max_became_unavailable":null,"max_al'
                    'ert_to_unavailable":null,"max_status_changed":null},"gate_sha256'
                    '":"ef2d0dff427221fbcc758df245a9013d38dbc91176d27349baebbefdbb45f'
                    'a7b","status":"pass","checks":[{"metric":"evaluated","operator":'
                    '"at_least","observed":7,"limit":1,"status":"pass"},{"metric":"al'
                    'ert_added","operator":"at_most","observed":0,"limit":0,"status":'
                    '"pass"}]}'
                ),
                "review_rules": (
                    '{"gate":{"schema_version":1,"name":"review-rules","min_evaluated'
                    '":4,"max_alert_added":3,"max_became_unavailable":0,"max_alert_to'
                    '_unavailable":0,"max_status_changed":3},"gate_sha256":"57907b693'
                    'fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca","status'
                    '":"pass","checks":[{"metric":"evaluated","operator":"at_least","'
                    'observed":7,"limit":4,"status":"pass"},{"metric":"alert_added","'
                    'operator":"at_most","observed":0,"limit":3,"status":"pass"},{"me'
                    'tric":"became_unavailable","operator":"at_most","observed":0,"li'
                    'mit":0,"status":"pass"},{"metric":"alert_to_unavailable","operat'
                    'or":"at_most","observed":0,"limit":0,"status":"pass"},{"metric":'
                    '"status_changed","operator":"at_most","observed":0,"limit":3,"st'
                    'atus":"pass"}]}'
                ),
            },
            "json": {
                "characters": 17948,
                "sha256": "9ff07fe36086fb7001d31201b44c76114dcc4dc27a9ee6a8b20143d6df4e1f6c",
            },
        },
        "no_release": {
            "csv": (
                "baseline_policy_sha256,candidate_policy_sha256,record_sha256,che"
                "cked_at_utc,generation,event_sha256,model_version,registry_commi"
                "t,source_sha256,recorded_health_status,baseline_status,candidate"
                "_status,baseline_window_assessments,candidate_window_assessments"
                ",changed_check_names,baseline_active_assessment_state,baseline_a"
                "ssessment_age_hours_state,baseline_consecutive_unhealthy_state,b"
                "aseline_unhealthy_share_percent_state,baseline_missing_pay_incre"
                "ase_pp_state,baseline_cumulative_missing_pay_drift_pp_state,cand"
                "idate_active_assessment_state,candidate_assessment_age_hours_sta"
                "te,candidate_consecutive_unhealthy_state,candidate_unhealthy_sha"
                "re_percent_state,candidate_missing_pay_increase_pp_state,candida"
                "te_cumulative_missing_pay_drift_pp_state\n"
            ),
            "gates": {
                "evidence_only": (
                    '{"gate":{"schema_version":1,"name":"evidence-only","min_evaluate'
                    'd":8,"max_alert_added":null,"max_became_unavailable":null,"max_a'
                    'lert_to_unavailable":null,"max_status_changed":null},"gate_sha25'
                    '6":"ac98ac9412224ee78db4b42bef13cd42ef41dbec6f46cc7bdc7630716131'
                    '76b6","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":0,"limit":8,"status":"fail"}]}'
                ),
                "example": (
                    '{"gate":{"schema_version":1,"name":"candidate-rollout-review","m'
                    'in_evaluated":10,"max_alert_added":3,"max_became_unavailable":0,'
                    '"max_alert_to_unavailable":0,"max_status_changed":5},"gate_sha25'
                    '6":"b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45'
                    'aaa4","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":0,"limit":10,"status":"fail"},{"metric":"'
                    'alert_added","operator":"at_most","observed":0,"limit":3,"status'
                    '":"pass"},{"metric":"became_unavailable","operator":"at_most","o'
                    'bserved":0,"limit":0,"status":"pass"},{"metric":"alert_to_unavai'
                    'lable","operator":"at_most","observed":0,"limit":0,"status":"pas'
                    's"},{"metric":"status_changed","operator":"at_most","observed":0'
                    ',"limit":5,"status":"pass"}]}'
                ),
                "no_added_alerts": (
                    '{"gate":{"schema_version":1,"name":"no-added-alerts","min_evalua'
                    'ted":1,"max_alert_added":0,"max_became_unavailable":null,"max_al'
                    'ert_to_unavailable":null,"max_status_changed":null},"gate_sha256'
                    '":"ef2d0dff427221fbcc758df245a9013d38dbc91176d27349baebbefdbb45f'
                    'a7b","status":"fail","checks":[{"metric":"evaluated","operator":'
                    '"at_least","observed":0,"limit":1,"status":"fail"},{"metric":"al'
                    'ert_added","operator":"at_most","observed":0,"limit":0,"status":'
                    '"pass"}]}'
                ),
                "review_rules": (
                    '{"gate":{"schema_version":1,"name":"review-rules","min_evaluated'
                    '":4,"max_alert_added":3,"max_became_unavailable":0,"max_alert_to'
                    '_unavailable":0,"max_status_changed":3},"gate_sha256":"57907b693'
                    'fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca","status'
                    '":"fail","checks":[{"metric":"evaluated","operator":"at_least","'
                    'observed":0,"limit":4,"status":"fail"},{"metric":"alert_added","'
                    'operator":"at_most","observed":0,"limit":3,"status":"pass"},{"me'
                    'tric":"became_unavailable","operator":"at_most","observed":0,"li'
                    'mit":0,"status":"pass"},{"metric":"alert_to_unavailable","operat'
                    'or":"at_most","observed":0,"limit":0,"status":"pass"},{"metric":'
                    '"status_changed","operator":"at_most","observed":0,"limit":3,"st'
                    'atus":"pass"}]}'
                ),
            },
            "json": (
                '{"total_records":0,"replay_last":50,"baseline_policy":{"schema_v'
                'ersion":1,"name":"ons-pay-quality-example","last":50,"max_assess'
                'ment_age_hours":36,"alert_after_unhealthy":3,"max_unhealthy_shar'
                'e_percent":50,"max_missing_pay_increase_pp":3,"max_cumulative_mi'
                'ssing_pay_drift_pp":8},"baseline_policy_sha256":"2aeb20c7e50a3d3'
                'a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b","candidate_po'
                'licy":{"schema_version":1,"name":"ons-pay-quality-sensitive","la'
                'st":20,"max_assessment_age_hours":24,"alert_after_unhealthy":2,"'
                'max_unhealthy_share_percent":40,"max_missing_pay_increase_pp":2,'
                '"max_cumulative_missing_pay_drift_pp":5},"candidate_policy_sha25'
                '6":"00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f8'
                '0b97","summary":{"evaluated":0,"status_unchanged":0,"status_chan'
                'ged":0,"check_evidence_changed":0,"alert_added":0,"alert_cleared'
                '":0,"alert_to_unavailable":0,"became_unavailable":0,"no_longer_u'
                'navailable":0,"first_checked_at_utc":null,"last_checked_at_utc":'
                'null},"transitions":[{"baseline":"ok","candidate":"ok","checkpoi'
                'nts":0},{"baseline":"ok","candidate":"alert","checkpoints":0},{"'
                'baseline":"ok","candidate":"unavailable","checkpoints":0},{"base'
                'line":"alert","candidate":"ok","checkpoints":0},{"baseline":"ale'
                'rt","candidate":"alert","checkpoints":0},{"baseline":"alert","ca'
                'ndidate":"unavailable","checkpoints":0},{"baseline":"unavailable'
                '","candidate":"ok","checkpoints":0},{"baseline":"unavailable","c'
                'andidate":"alert","checkpoints":0},{"baseline":"unavailable","ca'
                'ndidate":"unavailable","checkpoints":0}],"points":[]}'
            ),
        },
        "replay_last_true": "HistoryAlertError: replay_last must be an integer from 1 to 1000",
        "replay_last_zero": "HistoryAlertError: replay_last must be an integer from 1 to 1000",
        "reversed_last_4": {
            "csv": (
                "baseline_policy_sha256,candidate_policy_sha256,record_sha256,che"
                "cked_at_utc,generation,event_sha256,model_version,registry_commi"
                "t,source_sha256,recorded_health_status,baseline_status,candidate"
                "_status,baseline_window_assessments,candidate_window_assessments"
                ",changed_check_names,baseline_active_assessment_state,baseline_a"
                "ssessment_age_hours_state,baseline_consecutive_unhealthy_state,b"
                "aseline_unhealthy_share_percent_state,baseline_missing_pay_incre"
                "ase_pp_state,baseline_cumulative_missing_pay_drift_pp_state,cand"
                "idate_active_assessment_state,candidate_assessment_age_hours_sta"
                "te,candidate_consecutive_unhealthy_state,candidate_unhealthy_sha"
                "re_percent_state,candidate_missing_pay_increase_pp_state,candida"
                "te_cumulative_missing_pay_drift_pp_state\n"
                "e86779bef4277708156a8e9390a62e2f33faf9c9daf88a8eb2a287ffd5e83579"
                ",3f3659c3cbc88538c7b96638389a9e0ebad8ec62d8f145e51873574595b7d72"
                "8,58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e"
                "4a,2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b620781"
                "3d088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed8"
                "28085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc"
                "5523057a879,healthy,alert,ok,4,4,consecutive_unhealthy;unhealthy"
                "_share_percent;missing_pay_increase_pp;cumulative_missing_pay_dr"
                "ift_pp,pass,skipped,pass,pass,pass,alert,pass,skipped,pass,skipp"
                "ed,pass,pass\n"
                "e86779bef4277708156a8e9390a62e2f33faf9c9daf88a8eb2a287ffd5e83579"
                ",3f3659c3cbc88538c7b96638389a9e0ebad8ec62d8f145e51873574595b7d72"
                "8,6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653c"
                "ae,2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbe"
                "ed58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f"
                "0c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29"
                "aaef96cb520,unhealthy,alert,ok,5,5,consecutive_unhealthy;unhealt"
                "hy_share_percent;missing_pay_increase_pp;cumulative_missing_pay_"
                "drift_pp,pass,skipped,pass,alert,alert,alert,pass,skipped,pass,s"
                "kipped,pass,pass\n"
                "e86779bef4277708156a8e9390a62e2f33faf9c9daf88a8eb2a287ffd5e83579"
                ",3f3659c3cbc88538c7b96638389a9e0ebad8ec62d8f145e51873574595b7d72"
                "8,6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1"
                "a3,2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c"
                "545ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a78"
                "3b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca82"
                "60828ff2bfc,unhealthy,alert,alert,6,6,consecutive_unhealthy;unhe"
                "althy_share_percent;missing_pay_increase_pp;cumulative_missing_p"
                "ay_drift_pp,pass,skipped,pass,alert,alert,alert,pass,skipped,pas"
                "s,skipped,pass,alert\n"
                "e86779bef4277708156a8e9390a62e2f33faf9c9daf88a8eb2a287ffd5e83579"
                ",3f3659c3cbc88538c7b96638389a9e0ebad8ec62d8f145e51873574595b7d72"
                "8,b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a66"
                "8b,2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c"
                "545ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a78"
                "3b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca82"
                "60828ff2bfc,unhealthy,alert,alert,7,7,consecutive_unhealthy;unhe"
                "althy_share_percent;missing_pay_increase_pp;cumulative_missing_p"
                "ay_drift_pp,pass,skipped,alert,alert,alert,alert,pass,skipped,pa"
                "ss,skipped,pass,alert\n"
            ),
            "gates": {
                "evidence_only": (
                    '{"gate":{"schema_version":1,"name":"evidence-only","min_evaluate'
                    'd":8,"max_alert_added":null,"max_became_unavailable":null,"max_a'
                    'lert_to_unavailable":null,"max_status_changed":null},"gate_sha25'
                    '6":"ac98ac9412224ee78db4b42bef13cd42ef41dbec6f46cc7bdc7630716131'
                    '76b6","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":4,"limit":8,"status":"fail"}]}'
                ),
                "example": (
                    '{"gate":{"schema_version":1,"name":"candidate-rollout-review","m'
                    'in_evaluated":10,"max_alert_added":3,"max_became_unavailable":0,'
                    '"max_alert_to_unavailable":0,"max_status_changed":5},"gate_sha25'
                    '6":"b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45'
                    'aaa4","status":"fail","checks":[{"metric":"evaluated","operator"'
                    ':"at_least","observed":4,"limit":10,"status":"fail"},{"metric":"'
                    'alert_added","operator":"at_most","observed":0,"limit":3,"status'
                    '":"pass"},{"metric":"became_unavailable","operator":"at_most","o'
                    'bserved":0,"limit":0,"status":"pass"},{"metric":"alert_to_unavai'
                    'lable","operator":"at_most","observed":0,"limit":0,"status":"pas'
                    's"},{"metric":"status_changed","operator":"at_most","observed":2'
                    ',"limit":5,"status":"pass"}]}'
                ),
                "no_added_alerts": (
                    '{"gate":{"schema_version":1,"name":"no-added-alerts","min_evalua'
                    'ted":1,"max_alert_added":0,"max_became_unavailable":null,"max_al'
                    'ert_to_unavailable":null,"max_status_changed":null},"gate_sha256'
                    '":"ef2d0dff427221fbcc758df245a9013d38dbc91176d27349baebbefdbb45f'
                    'a7b","status":"pass","checks":[{"metric":"evaluated","operator":'
                    '"at_least","observed":4,"limit":1,"status":"pass"},{"metric":"al'
                    'ert_added","operator":"at_most","observed":0,"limit":0,"status":'
                    '"pass"}]}'
                ),
                "review_rules": (
                    '{"gate":{"schema_version":1,"name":"review-rules","min_evaluated'
                    '":4,"max_alert_added":3,"max_became_unavailable":0,"max_alert_to'
                    '_unavailable":0,"max_status_changed":3},"gate_sha256":"57907b693'
                    'fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca","status'
                    '":"pass","checks":[{"metric":"evaluated","operator":"at_least","'
                    'observed":4,"limit":4,"status":"pass"},{"metric":"alert_added","'
                    'operator":"at_most","observed":0,"limit":3,"status":"pass"},{"me'
                    'tric":"became_unavailable","operator":"at_most","observed":0,"li'
                    'mit":0,"status":"pass"},{"metric":"alert_to_unavailable","operat'
                    'or":"at_most","observed":0,"limit":0,"status":"pass"},{"metric":'
                    '"status_changed","operator":"at_most","observed":2,"limit":3,"st'
                    'atus":"pass"}]}'
                ),
            },
            "json": {
                "characters": 16252,
                "sha256": "691578ef1f715281ab41d5d0a8eb93107ba2b32a45f49a1cd710b062c29cb5ff",
            },
        },
    },
    "health": {
        "corrupt_active_table": {
            "json": (
                '{"generation":3,"event_sha256":"f22f2179db91491d2bc81e4b61208101'
                '15c9af1d253e69473e26eaff2d74daef","vintage":{"model_version":1,"'
                'registry_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","sou'
                'rce_sha256":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca'
                '8260828ff2bfc"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:00:27+00:00","vintage":{"model_version":1,"registry_commit":"e'
                '07ee6e594cc0141959e144a514a783b73b3b018","source_sha256":"58b739'
                '53159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"},"st'
                'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                ':"fail","observed":0,"threshold":1,"detail":"Curated '
                'receipt/hash check failed"},{"name":"table_contract","state":"sk'
                'ipped","observed":null,"threshold":null,"detail":"No trusted '
                'Parquet"},{"name":"source_freshness","state":"skipped","observed'
                '":null,"threshold":30,"detail":"No trusted source '
                'metadata"},{"name":"missing_pay_rate","state":"skipped","observe'
                'd":null,"threshold":20.0,"detail":"No trusted source row '
                'counts"},{"name":"refresh_audit_integrity","state":"pass","obser'
                'ved":1,"threshold":null,"detail":"Refresh audit log passed '
                'schema/identity checks"},{"name":"last_batch","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                'ipped","observed":0.003611111111111111,"threshold":null,"detail"'
                ':"No refresh-age SLA '
                'configured"}],"metrics":{"curation_integrity":0,"table_integrity'
                '":null,"source_age_days":null,"source_rows":null,"rows_without_p'
                'ay":null,"missing_pay_percent":null,"geography_year_rows":null,"'
                'local_authority_yoy_rows":null,"refresh_audit_integrity":1,"last'
                '_batch_success":1,"last_vintage_refresh_age_hours":0.00361111111'
                '1111111},"latest_batch_run_id":"00000000000000000000000000000001'
                '","latest_vintage_success_run_id":"00000000000000000000000000000'
                '001"},"failed_checks":["curation_integrity"],"advice":{"action":'
                '"investigate","reason":"Failures include integrity, freshness, '
                "or shared refresh operations; a rollback is not demonstrated to "
                'repair them.","to_generation":null,"target":null,"reviewed_candi'
                'dates":[]}}'
            ),
            "prometheus": (
                "# HELP dpl_ons_pay_monitor_healthy All configured health checks "
                "passed (1=yes).\n"
                "# TYPE dpl_ons_pay_monitor_healthy gauge\n"
                'dpl_ons_pay_monitor_healthy{model_version="1",registry_commit="e'
                '07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b73953'
                '159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_monitor_checked_at_seconds UTC Unix time of "
                "the last completed monitoring evaluation.\n"
                "# TYPE dpl_ons_pay_monitor_checked_at_seconds gauge\n"
                'dpl_ons_pay_monitor_checked_at_seconds{model_version="1",registr'
                'y_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha25'
                '6="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2'
                'bfc"} 1796644827\n'
                "# HELP dpl_ons_pay_monitor_checks_failed Number of failed "
                "monitoring checks.\n"
                "# TYPE dpl_ons_pay_monitor_checks_failed gauge\n"
                'dpl_ons_pay_monitor_checks_failed{model_version="1",registry_com'
                'mit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58'
                'b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_monitor_checks_skipped Number of skipped "
                "monitoring checks, including unconfigured SLAs.\n"
                "# TYPE dpl_ons_pay_monitor_checks_skipped gauge\n"
                'dpl_ons_pay_monitor_checks_skipped{model_version="1",registry_co'
                'mmit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="5'
                '8b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 4\n'
                "# HELP dpl_ons_pay_curation_integrity Pinned curation receipt "
                "and content hashes verified (1=yes).\n"
                "# TYPE dpl_ons_pay_curation_integrity gauge\n"
                'dpl_ons_pay_curation_integrity{model_version="1",registry_commit'
                '="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b73'
                '953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 0\n'
                "# HELP dpl_ons_pay_refresh_audit_integrity Refresh audit log is "
                "present and valid (1=yes).\n"
                "# TYPE dpl_ons_pay_refresh_audit_integrity gauge\n"
                'dpl_ons_pay_refresh_audit_integrity{model_version="1",registry_c'
                'ommit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="'
                '58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_last_batch_success Latest ONS pay refresh "
                "batch succeeded (1=yes).\n"
                "# TYPE dpl_ons_pay_last_batch_success gauge\n"
                'dpl_ons_pay_last_batch_success{model_version="1",registry_commit'
                '="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b73'
                '953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 1\n'
                "# HELP dpl_ons_pay_last_vintage_refresh_age_hours Hours since "
                "last successful refresh of this pinned vintage.\n"
                "# TYPE dpl_ons_pay_last_vintage_refresh_age_hours gauge\n"
                'dpl_ons_pay_last_vintage_refresh_age_hours{model_version="1",reg'
                'istry_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_s'
                'ha256="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826082'
                '8ff2bfc"} 0.003611111111111111\n'
                "# HELP dpl_ons_pay_release_generation Generation of the locally "
                "and explicitly activated ONS pay vintage.\n"
                "# TYPE dpl_ons_pay_release_generation gauge\n"
                'dpl_ons_pay_release_generation{model_version="1",registry_commit'
                '="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha256="58b73'
                '953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"} 3\n'
                "# HELP dpl_ons_pay_release_rollback_recommended A verified "
                "earlier pin merits manual rollback review (1=yes).\n"
                "# TYPE dpl_ons_pay_release_rollback_recommended gauge\n"
                'dpl_ons_pay_release_rollback_recommended{model_version="1",regis'
                'try_commit="e07ee6e594cc0141959e144a514a783b73b3b018",source_sha'
                '256="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828f'
                'f2bfc"} 0\n'
                "# HELP dpl_ons_pay_release_rollback_candidates_reviewed "
                "Distinct earlier activated pins examined for rollback.\n"
                "# TYPE dpl_ons_pay_release_rollback_candidates_reviewed gauge\n"
                'dpl_ons_pay_release_rollback_candidates_reviewed{model_version="'
                '1",registry_commit="e07ee6e594cc0141959e144a514a783b73b3b018",so'
                'urce_sha256="58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca'
                '8260828ff2bfc"} 0\n'
            ),
        },
        "fractional_source_age": "MonitorError: max_source_age_days must be an integer",
        "invalid_threshold": "MonitorError: max_missing_pay_percent cannot exceed 100.0",
        "missing_pay_only": {
            "json": (
                '{"generation":2,"event_sha256":"dc3e4b6ad1c385d218920ec8f3cc1f73'
                'ef2e2dc6d013e40b94633fe3e56d7360","vintage":{"model_version":1,"'
                'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:00:19+00:00","vintage":{"model_version":1,"registry_commit":"4'
                '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                'and lineage checks passed"},{"name":"source_freshness","state":"'
                'skipped","observed":11,"threshold":null,"detail":"No source-age '
                'SLA configured"},{"name":"missing_pay_rate","state":"fail","obse'
                'rved":28.571428571428573,"threshold":20.0,"detail":"Missing pay '
                'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                "passed schema/identity "
                'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                'hold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                'ipped","observed":0.001388888888888889,"threshold":null,"detail"'
                ':"No refresh-age SLA '
                'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":2,"m'
                'issing_pay_percent":28.571428571428573,"geography_year_rows":5,"'
                'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                'tch_success":1,"last_vintage_refresh_age_hours":0.00138888888888'
                '8889},"latest_batch_run_id":"00000000000000000000000000000001","'
                'latest_vintage_success_run_id":"00000000000000000000000000000001'
                '"},"failed_checks":["missing_pay_rate"],"advice":{"action":"revi'
                'ew_rollback","reason":"An earlier activated pin passes the same '
                "health checks and the read-only rollback preflight. Review "
                'before any manual apply.","to_generation":1,"target":{"model_ver'
                'sion":1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b0'
                '84e","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1d'
                'de0778bc9fc5523057a879"},"reviewed_candidates":[{"generation":1,'
                '"vintage":{"model_version":1,"registry_commit":"38c66b4c32273b1e'
                '31bde099df5ed828085b084e","source_sha256":"e35cd19acb267c9b9d941'
                'a567da1742efdf4394b1dde0778bc9fc5523057a879"},"status":"healthy"'
                ',"failed_checks":[]}]}}'
            ),
            "prometheus": {
                "characters": 6467,
                "sha256": "b9d8ee84f0a228c87012096a11ba6bdac842c741d8a3e718e3422d2f9fa63e8c",
            },
        },
        "naive_reference": "MonitorError: monitoring reference timestamp must be timezone-aware",
        "no_thresholds": {
            "json": (
                '{"generation":2,"event_sha256":"dc3e4b6ad1c385d218920ec8f3cc1f73'
                'ef2e2dc6d013e40b94633fe3e56d7360","vintage":{"model_version":1,"'
                'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:00:18+00:00","vintage":{"model_version":1,"registry_commit":"4'
                '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                'atus":"healthy","checks":[{"name":"curation_integrity","state":"'
                'pass","observed":1,"threshold":1,"detail":"Pinned '
                'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                'and lineage checks passed"},{"name":"source_freshness","state":"'
                'skipped","observed":11,"threshold":null,"detail":"No source-age '
                'SLA configured"},{"name":"missing_pay_rate","state":"skipped","o'
                'bserved":28.571428571428573,"threshold":null,"detail":"No '
                "suppression-rate SLA "
                'configured"},{"name":"refresh_audit_integrity","state":"pass","o'
                'bserved":1,"threshold":null,"detail":"Refresh audit log passed '
                'schema/identity checks"},{"name":"last_batch","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                'ipped","observed":0.0011111111111111111,"threshold":null,"detail'
                '":"No refresh-age SLA '
                'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":2,"m'
                'issing_pay_percent":28.571428571428573,"geography_year_rows":5,"'
                'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                'tch_success":1,"last_vintage_refresh_age_hours":0.00111111111111'
                '11111},"latest_batch_run_id":"00000000000000000000000000000001",'
                '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                '1"},"failed_checks":[],"advice":{"action":"keep","reason":"Activ'
                "e release passes every configured "
                'check.","to_generation":null,"target":null,"reviewed_candidates":[]}}'
            ),
            "prometheus": {
                "characters": 6092,
                "sha256": "cb7b2d5e7d052cb79a1b11d78136f02f7a37b0ee5ffd46268646f359a92e9848",
            },
        },
        "records_after_stale": {},
        "refresh_age": {
            "json": (
                '{"generation":2,"event_sha256":"dc3e4b6ad1c385d218920ec8f3cc1f73'
                'ef2e2dc6d013e40b94633fe3e56d7360","vintage":{"model_version":1,"'
                'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:00:20+00:00","vintage":{"model_version":1,"registry_commit":"4'
                '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                'and lineage checks passed"},{"name":"source_freshness","state":"'
                'skipped","observed":11,"threshold":null,"detail":"No source-age '
                'SLA configured"},{"name":"missing_pay_rate","state":"fail","obse'
                'rved":28.571428571428573,"threshold":20.0,"detail":"Missing pay '
                'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                "passed schema/identity "
                'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                'hold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"fa'
                'il","observed":0.0016666666666666668,"threshold":0.0,"detail":"S'
                "elected vintage refresh age breached "
                'SLA"}],"metrics":{"curation_integrity":1,"table_integrity":1,"so'
                'urce_age_days":11,"source_rows":7,"rows_without_pay":2,"missing_'
                'pay_percent":28.571428571428573,"geography_year_rows":5,"local_a'
                'uthority_yoy_rows":6,"refresh_audit_integrity":1,"last_batch_suc'
                'cess":1,"last_vintage_refresh_age_hours":0.0016666666666666668},'
                '"latest_batch_run_id":"00000000000000000000000000000001","latest'
                '_vintage_success_run_id":"00000000000000000000000000000001"},"fa'
                'iled_checks":["missing_pay_rate","refresh_recency"],"advice":{"a'
                'ction":"investigate","reason":"Failures include integrity, '
                "freshness, or shared refresh operations; a rollback is not "
                "demonstrated to repair "
                'them.","to_generation":null,"target":null,"reviewed_candidates":[]}}'
            ),
            "prometheus": {
                "characters": 6092,
                "sha256": "8693253b7eab9716ecc15a1591fd384312f3d6ac9e583058c540521972b610de",
            },
        },
        "source_age": {
            "json": (
                '{"generation":2,"event_sha256":"dc3e4b6ad1c385d218920ec8f3cc1f73'
                'ef2e2dc6d013e40b94633fe3e56d7360","vintage":{"model_version":1,"'
                'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:00:21+00:00","vintage":{"model_version":1,"registry_commit":"4'
                '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                'and lineage checks passed"},{"name":"source_freshness","state":"'
                'fail","observed":11,"threshold":5,"detail":"Source retrieval '
                'age breached SLA"},{"name":"missing_pay_rate","state":"fail","ob'
                'served":28.571428571428573,"threshold":20.0,"detail":"Missing '
                'pay share breached SLA"},{"name":"refresh_audit_integrity","stat'
                'e":"pass","observed":1,"threshold":null,"detail":"Refresh audit '
                "log passed schema/identity "
                'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                'hold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                'ipped","observed":0.0019444444444444444,"threshold":null,"detail'
                '":"No refresh-age SLA '
                'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":2,"m'
                'issing_pay_percent":28.571428571428573,"geography_year_rows":5,"'
                'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                'tch_success":1,"last_vintage_refresh_age_hours":0.00194444444444'
                '44444},"latest_batch_run_id":"00000000000000000000000000000001",'
                '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                '1"},"failed_checks":["source_freshness","missing_pay_rate"],"adv'
                'ice":{"action":"investigate","reason":"Failures include '
                "integrity, freshness, or shared refresh operations; a rollback "
                "is not demonstrated to repair "
                'them.","to_generation":null,"target":null,"reviewed_candidates":[]}}'
            ),
            "prometheus": {
                "characters": 6092,
                "sha256": "16a6a40470041616657cf616b25c970d77ffe5bad9c75c1adfa8174885bef980",
            },
        },
        "stale_record": "ReleaseHistoryError: active generation changed before recording; retry",
        "strict_missing_pay": {
            "json": (
                '{"generation":2,"event_sha256":"dc3e4b6ad1c385d218920ec8f3cc1f73'
                'ef2e2dc6d013e40b94633fe3e56d7360","vintage":{"model_version":1,"'
                'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                '2:00:22+00:00","vintage":{"model_version":1,"registry_commit":"4'
                '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                'and lineage checks passed"},{"name":"source_freshness","state":"'
                'skipped","observed":11,"threshold":null,"detail":"No source-age '
                'SLA configured"},{"name":"missing_pay_rate","state":"fail","obse'
                'rved":28.571428571428573,"threshold":10.0,"detail":"Missing pay '
                'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                "passed schema/identity "
                'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                'hold":1,"detail":"Latest refresh batch '
                'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                'served":1,"threshold":1,"detail":"Selected vintage has a '
                'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                'ipped","observed":0.0022222222222222222,"threshold":null,"detail'
                '":"No refresh-age SLA '
                'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":2,"m'
                'issing_pay_percent":28.571428571428573,"geography_year_rows":5,"'
                'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                'tch_success":1,"last_vintage_refresh_age_hours":0.00222222222222'
                '22222},"latest_batch_run_id":"00000000000000000000000000000001",'
                '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                '1"},"failed_checks":["missing_pay_rate"],"advice":{"action":"inv'
                'estigate","reason":"The active missing-pay SLA is breached, but '
                "no earlier activated vintage passed every monitoring and "
                'rollback preflight check.","to_generation":null,"target":null,"r'
                'eviewed_candidates":[{"generation":1,"vintage":{"model_version":'
                '1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b084e","'
                'source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778'
                'bc9fc5523057a879"},"status":"unhealthy","failed_checks":["missin'
                'g_pay_rate"]}]}}'
            ),
            "prometheus": {
                "characters": 6092,
                "sha256": "3226e32ed74539440f66a501b475a9fbf69a4fb0bcf7c1ff7737f66ddd95a3d6",
            },
        },
    },
    "history": {
        "damaged": {
            "archive_is_a_file": "ReleaseHistoryError: unsafe release-health archive directory",
            "bad_run_id": "ReleaseHistoryError: invalid recorded refresh run ID",
            "future_dated": "ReleaseHistoryError: health assessment timestamp is in the future",
            "missing_release_head": (
                "ReleaseHistoryError: recorded assessments lack a verified release chain"
            ),
            "noncanonical_record": (
                "ReleaseHistoryError: cannot read valid health assessment <- "
                "ReleaseHistoryError: noncanonical health assessment JSON"
            ),
            "not_utc": "ReleaseHistoryError: health record timestamp must be UTC",
            "record_into_a_file": "ReleaseHistoryError: unsafe release-health archive directory",
            "renamed_record": "ReleaseHistoryError: content-addressed assessment hash mismatch",
            "restored": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                    ",2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    "555555555555556,review_rollback,4\n"
                ),
                "json": (
                    '{"total_records":7,"summary":{"assessments":1,"generations":1,"h'
                    'ealthy_assessments":0,"unhealthy_assessments":1,"healthy_to_unhe'
                    'althy":0,"unhealthy_to_healthy":0,"rollback_reviews":1,"first_ch'
                    'ecked_at_utc":"2026-12-07T12:00:34+00:00","last_checked_at_utc":'
                    '"2026-12-07T12:00:34+00:00","missing_pay_change_pp":0.0},"by_gen'
                    'eration":[{"generation":6,"vintage":{"model_version":1,"registry'
                    '_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","source_sha2'
                    '56":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828f'
                    'f2bfc"},"assessments":1,"unhealthy_assessments":1,"first_checked'
                    '_at_utc":"2026-12-07T12:00:34+00:00","last_checked_at_utc":"2026'
                    '-12-07T12:00:34+00:00","latest_status":"unhealthy","missing_pay_'
                    'change_pp":0.0}],"samples":[{"record_sha256":"b6cd25df0e94f38a33'
                    'f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b","checked_at_utc"'
                    ':"2026-12-07T12:00:34+00:00","generation":6,"event_sha256":"14aa'
                    '6cca79c898fe417756bf5db72938c545ebcc739a13cec68b2c8bf098c370","v'
                    'intage":{"model_version":1,"registry_commit":"e07ee6e594cc014195'
                    '9e144a514a783b73b3b018","source_sha256":"58b73953159a0b8bf091217'
                    '6dde01b65be52143d5940aa73dca8260828ff2bfc"},"status":"unhealthy"'
                    ',"failed_checks":["missing_pay_rate"],"missing_pay_percent":42.8'
                    '57142857142854,"source_age_days":11,"refresh_age_hours":0.005555'
                    '555555555556,"advice":"review_rollback","rollback_to_generation":4}]}'
                ),
            },
            "stray_file": "ReleaseHistoryError: unrecognized health assessment filename",
            "tampered_record": "ReleaseHistoryError: content-addressed assessment hash mismatch",
            "unknown_pipeline": "ReleaseHistoryError: unknown health history record schema",
            "unknown_schema": "ReleaseHistoryError: unknown health history record schema",
            "unknown_status": "ReleaseHistoryError: unknown health monitor status",
        },
        "records": {
            "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a.json": (
                "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a"
            ),
            "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae.json": (
                "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae"
            ),
            "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e.json": (
                "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e"
            ),
            "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3.json": (
                "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
            ),
            "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b.json": (
                "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
            ),
            "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7.json": (
                "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7"
            ),
            "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c.json": (
                "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c"
            ),
        },
        "steps": {
            "empty_trends": (
                '{"total_records":0,"summary":{"assessments":0,"generations":0,"h'
                'ealthy_assessments":0,"unhealthy_assessments":0,"healthy_to_unhe'
                'althy":0,"unhealthy_to_healthy":0,"rollback_reviews":0,"first_ch'
                'ecked_at_utc":null,"last_checked_at_utc":null,"missing_pay_chang'
                'e_pp":null},"by_generation":[],"samples":[]}'
            ),
            "generation_1": {
                "json": (
                    '{"generation":1,"event_sha256":"df9153132812e8fe919e1248a81947c2'
                    '64da94b72b586925160768257aac6573","vintage":{"model_version":1,"'
                    'registry_commit":"38c66b4c32273b1e31bde099df5ed828085b084e","sou'
                    'rce_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9'
                    'fc5523057a879"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:17+00:00","vintage":{"model_version":1,"registry_commit":"3'
                    '8c66b4c32273b1e31bde099df5ed828085b084e","source_sha256":"e35cd1'
                    '9acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"},"st'
                    'atus":"healthy","checks":[{"name":"curation_integrity","state":"'
                    'pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"pass","obse'
                    'rved":14.285714285714286,"threshold":20.0,"detail":"Missing pay '
                    'share within SLA"},{"name":"refresh_audit_integrity","state":"pa'
                    'ss","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.0008333333333333334,"threshold":null,"detail'
                    '":"No refresh-age SLA '
                    'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                    '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":1,"m'
                    'issing_pay_percent":14.285714285714286,"geography_year_rows":5,"'
                    'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                    'tch_success":1,"last_vintage_refresh_age_hours":0.00083333333333'
                    '33334},"latest_batch_run_id":"00000000000000000000000000000001",'
                    '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                    '1"},"failed_checks":[],"advice":{"action":"keep","reason":"Activ'
                    "e release passes every configured "
                    'check.","to_generation":null,"target":null,"reviewed_candidates":[]}}'
                ),
                "prometheus": {
                    "characters": 6092,
                    "sha256": "baa54cb1d64d8d61e1d6f5f4c6562f2b01e65ec1e6a30375d94c159896ca0a08",
                },
                "record_sha256": (
                    "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c"
                ),
            },
            "generation_2": {
                "json": (
                    '{"generation":2,"event_sha256":"08a1cc226c5b15774605aa408404bac4'
                    '392ac9a6f68d152387fe4b90ff15d3f0","vintage":{"model_version":1,"'
                    'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                    'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                    '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:20+00:00","vintage":{"model_version":1,"registry_commit":"4'
                    '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                    'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                    'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                    ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"fail","obse'
                    'rved":28.571428571428573,"threshold":20.0,"detail":"Missing pay '
                    'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                    'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.0016666666666666668,"threshold":null,"detail'
                    '":"No refresh-age SLA '
                    'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                    '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":2,"m'
                    'issing_pay_percent":28.571428571428573,"geography_year_rows":5,"'
                    'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                    'tch_success":1,"last_vintage_refresh_age_hours":0.00166666666666'
                    '66668},"latest_batch_run_id":"00000000000000000000000000000001",'
                    '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                    '1"},"failed_checks":["missing_pay_rate"],"advice":{"action":"rev'
                    'iew_rollback","reason":"An earlier activated pin passes the '
                    "same health checks and the read-only rollback preflight. Review "
                    'before any manual apply.","to_generation":1,"target":{"model_ver'
                    'sion":1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b0'
                    '84e","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1d'
                    'de0778bc9fc5523057a879"},"reviewed_candidates":[{"generation":1,'
                    '"vintage":{"model_version":1,"registry_commit":"38c66b4c32273b1e'
                    '31bde099df5ed828085b084e","source_sha256":"e35cd19acb267c9b9d941'
                    'a567da1742efdf4394b1dde0778bc9fc5523057a879"},"status":"healthy"'
                    ',"failed_checks":[]}]}}'
                ),
                "prometheus": {
                    "characters": 6468,
                    "sha256": "d4a645dfae3b57a2ff6fe23338960b4f9034a1d291d486cce2a589a3cf9a0dbf",
                },
                "record_sha256": (
                    "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7"
                ),
            },
            "generation_3": {
                "json": (
                    '{"generation":3,"event_sha256":"998dd69e8f4a9de9b3d58792ea265ac9'
                    'dd5f7d05705d5749cab86c7ab28f5e9b","vintage":{"model_version":1,"'
                    'registry_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","sou'
                    'rce_sha256":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca'
                    '8260828ff2bfc"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:23+00:00","vintage":{"model_version":1,"registry_commit":"e'
                    '07ee6e594cc0141959e144a514a783b73b3b018","source_sha256":"58b739'
                    '53159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"},"st'
                    'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                    ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"fail","obse'
                    'rved":42.857142857142854,"threshold":20.0,"detail":"Missing pay '
                    'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                    'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.0025,"threshold":null,"detail":"No '
                    'refresh-age SLA configured"}],"metrics":{"curation_integrity":1,'
                    '"table_integrity":1,"source_age_days":11,"source_rows":7,"rows_w'
                    'ithout_pay":3,"missing_pay_percent":42.857142857142854,"geograph'
                    'y_year_rows":5,"local_authority_yoy_rows":6,"refresh_audit_integ'
                    'rity":1,"last_batch_success":1,"last_vintage_refresh_age_hours":'
                    '0.0025},"latest_batch_run_id":"00000000000000000000000000000001"'
                    ',"latest_vintage_success_run_id":"000000000000000000000000000000'
                    '01"},"failed_checks":["missing_pay_rate"],"advice":{"action":"re'
                    'view_rollback","reason":"An earlier activated pin passes the '
                    "same health checks and the read-only rollback preflight. Review "
                    'before any manual apply.","to_generation":1,"target":{"model_ver'
                    'sion":1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b0'
                    '84e","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1d'
                    'de0778bc9fc5523057a879"},"reviewed_candidates":[{"generation":2,'
                    '"vintage":{"model_version":1,"registry_commit":"40bdc12af0786ef6'
                    '0b83a5c176d17f0c6004eddd","source_sha256":"fb7849ca0ec2048d3f1c3'
                    '04c7ea095708165286d1646845fd8d29aaef96cb520"},"status":"unhealth'
                    'y","failed_checks":["missing_pay_rate"]},{"generation":1,"vintag'
                    'e":{"model_version":1,"registry_commit":"38c66b4c32273b1e31bde09'
                    '9df5ed828085b084e","source_sha256":"e35cd19acb267c9b9d941a567da1'
                    '742efdf4394b1dde0778bc9fc5523057a879"},"status":"healthy","faile'
                    'd_checks":[]}]}}'
                ),
                "prometheus": {
                    "characters": 6453,
                    "sha256": "063c73e77e48a65a938716ce5204b800bcb7b439caf6e970e8f79492d5697fb1",
                },
                "record_sha256": (
                    "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e"
                ),
            },
            "generation_4": {
                "json": (
                    '{"generation":4,"event_sha256":"e180c4f3e79b415e26f9ad4542b62078'
                    '13d088e07670e8423f582df9b07d3615","vintage":{"model_version":1,"'
                    'registry_commit":"38c66b4c32273b1e31bde099df5ed828085b084e","sou'
                    'rce_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9'
                    'fc5523057a879"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:26+00:00","vintage":{"model_version":1,"registry_commit":"3'
                    '8c66b4c32273b1e31bde099df5ed828085b084e","source_sha256":"e35cd1'
                    '9acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5523057a879"},"st'
                    'atus":"healthy","checks":[{"name":"curation_integrity","state":"'
                    'pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"pass","obse'
                    'rved":14.285714285714286,"threshold":20.0,"detail":"Missing pay '
                    'share within SLA"},{"name":"refresh_audit_integrity","state":"pa'
                    'ss","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.0033333333333333335,"threshold":null,"detail'
                    '":"No refresh-age SLA '
                    'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                    '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":1,"m'
                    'issing_pay_percent":14.285714285714286,"geography_year_rows":5,"'
                    'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                    'tch_success":1,"last_vintage_refresh_age_hours":0.00333333333333'
                    '33335},"latest_batch_run_id":"00000000000000000000000000000001",'
                    '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                    '1"},"failed_checks":[],"advice":{"action":"keep","reason":"Activ'
                    "e release passes every configured "
                    'check.","to_generation":null,"target":null,"reviewed_candidates":[]}}'
                ),
                "prometheus": {
                    "characters": 6092,
                    "sha256": "60ba37cc04a6f6e71e4ca2dacccefe5b9a75e5b65797bc81788ede312e108795",
                },
                "record_sha256": (
                    "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a"
                ),
            },
            "generation_5": {
                "json": (
                    '{"generation":5,"event_sha256":"2c57f3991f8659116692cb84e0d498cb'
                    'eed58c21ae5f53e891c076c156c81a8d","vintage":{"model_version":1,"'
                    'registry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sou'
                    'rce_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d'
                    '29aaef96cb520"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:29+00:00","vintage":{"model_version":1,"registry_commit":"4'
                    '0bdc12af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849'
                    'ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"st'
                    'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                    ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"fail","obse'
                    'rved":28.571428571428573,"threshold":20.0,"detail":"Missing pay '
                    'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                    'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.004166666666666667,"threshold":null,"detail"'
                    ':"No refresh-age SLA '
                    'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                    '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":2,"m'
                    'issing_pay_percent":28.571428571428573,"geography_year_rows":5,"'
                    'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                    'tch_success":1,"last_vintage_refresh_age_hours":0.00416666666666'
                    '6667},"latest_batch_run_id":"00000000000000000000000000000001","'
                    'latest_vintage_success_run_id":"00000000000000000000000000000001'
                    '"},"failed_checks":["missing_pay_rate"],"advice":{"action":"revi'
                    'ew_rollback","reason":"An earlier activated pin passes the same '
                    "health checks and the read-only rollback preflight. Review "
                    'before any manual apply.","to_generation":4,"target":{"model_ver'
                    'sion":1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b0'
                    '84e","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1d'
                    'de0778bc9fc5523057a879"},"reviewed_candidates":[{"generation":4,'
                    '"vintage":{"model_version":1,"registry_commit":"38c66b4c32273b1e'
                    '31bde099df5ed828085b084e","source_sha256":"e35cd19acb267c9b9d941'
                    'a567da1742efdf4394b1dde0778bc9fc5523057a879"},"status":"healthy"'
                    ',"failed_checks":[]}]}}'
                ),
                "prometheus": {
                    "characters": 6467,
                    "sha256": "12e1081e91c667a2171eb8e5d4f49748ab07c53818623db88cab17fb13a58b29",
                },
                "record_sha256": (
                    "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae"
                ),
            },
            "generation_6": {
                "json": (
                    '{"generation":6,"event_sha256":"14aa6cca79c898fe417756bf5db72938'
                    'c545ebcc739a13cec68b2c8bf098c370","vintage":{"model_version":1,"'
                    'registry_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","sou'
                    'rce_sha256":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca'
                    '8260828ff2bfc"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:32+00:00","vintage":{"model_version":1,"registry_commit":"e'
                    '07ee6e594cc0141959e144a514a783b73b3b018","source_sha256":"58b739'
                    '53159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"},"st'
                    'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                    ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"fail","obse'
                    'rved":42.857142857142854,"threshold":20.0,"detail":"Missing pay '
                    'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                    'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.005,"threshold":null,"detail":"No '
                    'refresh-age SLA configured"}],"metrics":{"curation_integrity":1,'
                    '"table_integrity":1,"source_age_days":11,"source_rows":7,"rows_w'
                    'ithout_pay":3,"missing_pay_percent":42.857142857142854,"geograph'
                    'y_year_rows":5,"local_authority_yoy_rows":6,"refresh_audit_integ'
                    'rity":1,"last_batch_success":1,"last_vintage_refresh_age_hours":'
                    '0.005},"latest_batch_run_id":"00000000000000000000000000000001",'
                    '"latest_vintage_success_run_id":"0000000000000000000000000000000'
                    '1"},"failed_checks":["missing_pay_rate"],"advice":{"action":"rev'
                    'iew_rollback","reason":"An earlier activated pin passes the '
                    "same health checks and the read-only rollback preflight. Review "
                    'before any manual apply.","to_generation":4,"target":{"model_ver'
                    'sion":1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b0'
                    '84e","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1d'
                    'de0778bc9fc5523057a879"},"reviewed_candidates":[{"generation":5,'
                    '"vintage":{"model_version":1,"registry_commit":"40bdc12af0786ef6'
                    '0b83a5c176d17f0c6004eddd","source_sha256":"fb7849ca0ec2048d3f1c3'
                    '04c7ea095708165286d1646845fd8d29aaef96cb520"},"status":"unhealth'
                    'y","failed_checks":["missing_pay_rate"]},{"generation":4,"vintag'
                    'e":{"model_version":1,"registry_commit":"38c66b4c32273b1e31bde09'
                    '9df5ed828085b084e","source_sha256":"e35cd19acb267c9b9d941a567da1'
                    '742efdf4394b1dde0778bc9fc5523057a879"},"status":"healthy","faile'
                    'd_checks":[]}]}}'
                ),
                "prometheus": {
                    "characters": 6452,
                    "sha256": "6f74368e2c88975288286a29d4b5652e3f8841534a83ea9e2c4afe086ba20c11",
                },
                "record_sha256": (
                    "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
                ),
            },
            "generation_6_again": {
                "json": (
                    '{"generation":6,"event_sha256":"14aa6cca79c898fe417756bf5db72938'
                    'c545ebcc739a13cec68b2c8bf098c370","vintage":{"model_version":1,"'
                    'registry_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","sou'
                    'rce_sha256":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca'
                    '8260828ff2bfc"},"active_monitor":{"checked_at_utc":"2026-12-07T1'
                    '2:00:34+00:00","vintage":{"model_version":1,"registry_commit":"e'
                    '07ee6e594cc0141959e144a514a783b73b3b018","source_sha256":"58b739'
                    '53159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"},"st'
                    'atus":"unhealthy","checks":[{"name":"curation_integrity","state"'
                    ':"pass","observed":1,"threshold":1,"detail":"Pinned '
                    'receipts/hashes match"},{"name":"table_contract","state":"pass",'
                    '"observed":1,"threshold":1,"detail":"Silver/Gold row, schema, '
                    'and lineage checks passed"},{"name":"source_freshness","state":"'
                    'pass","observed":11,"threshold":30,"detail":"Source retrieval '
                    'age within SLA"},{"name":"missing_pay_rate","state":"fail","obse'
                    'rved":42.857142857142854,"threshold":20.0,"detail":"Missing pay '
                    'share breached SLA"},{"name":"refresh_audit_integrity","state":"'
                    'pass","observed":1,"threshold":null,"detail":"Refresh audit log '
                    "passed schema/identity "
                    'checks"},{"name":"last_batch","state":"pass","observed":1,"thres'
                    'hold":1,"detail":"Latest refresh batch '
                    'succeeded"},{"name":"vintage_refresh_success","state":"pass","ob'
                    'served":1,"threshold":1,"detail":"Selected vintage has a '
                    'successful refresh audit"},{"name":"refresh_recency","state":"sk'
                    'ipped","observed":0.005555555555555556,"threshold":null,"detail"'
                    ':"No refresh-age SLA '
                    'configured"}],"metrics":{"curation_integrity":1,"table_integrity'
                    '":1,"source_age_days":11,"source_rows":7,"rows_without_pay":3,"m'
                    'issing_pay_percent":42.857142857142854,"geography_year_rows":5,"'
                    'local_authority_yoy_rows":6,"refresh_audit_integrity":1,"last_ba'
                    'tch_success":1,"last_vintage_refresh_age_hours":0.00555555555555'
                    '5556},"latest_batch_run_id":"00000000000000000000000000000001","'
                    'latest_vintage_success_run_id":"00000000000000000000000000000001'
                    '"},"failed_checks":["missing_pay_rate"],"advice":{"action":"revi'
                    'ew_rollback","reason":"An earlier activated pin passes the same '
                    "health checks and the read-only rollback preflight. Review "
                    'before any manual apply.","to_generation":4,"target":{"model_ver'
                    'sion":1,"registry_commit":"38c66b4c32273b1e31bde099df5ed828085b0'
                    '84e","source_sha256":"e35cd19acb267c9b9d941a567da1742efdf4394b1d'
                    'de0778bc9fc5523057a879"},"reviewed_candidates":[{"generation":5,'
                    '"vintage":{"model_version":1,"registry_commit":"40bdc12af0786ef6'
                    '0b83a5c176d17f0c6004eddd","source_sha256":"fb7849ca0ec2048d3f1c3'
                    '04c7ea095708165286d1646845fd8d29aaef96cb520"},"status":"unhealth'
                    'y","failed_checks":["missing_pay_rate"]},{"generation":4,"vintag'
                    'e":{"model_version":1,"registry_commit":"38c66b4c32273b1e31bde09'
                    '9df5ed828085b084e","source_sha256":"e35cd19acb267c9b9d941a567da1'
                    '742efdf4394b1dde0778bc9fc5523057a879"},"status":"healthy","faile'
                    'd_checks":[]}]}}'
                ),
                "prometheus": {
                    "characters": 6467,
                    "sha256": "bf54b0879fe1bf55233dc282467abc56b50379f9001ee960dde82e13d69cb560",
                },
                "record_sha256": (
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                ),
            },
            "no_release": (
                "ReleaseHealthError: no active release; bootstrap a pinned vintage first"
            ),
            "records": {
                "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a.json": (
                    "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a"
                ),
                "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae.json": (
                    "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae"
                ),
                "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e.json": (
                    "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e"
                ),
                "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3.json": (
                    "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
                ),
                "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b.json": (
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                ),
                "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7.json": (
                    "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7"
                ),
                "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c.json": (
                    "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c"
                ),
            },
        },
        "trends": {
            "default": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c"
                    ",2026-12-07T12:00:17+00:00,1,df9153132812e8fe919e1248a81947c264d"
                    "a94b72b586925160768257aac6573,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.0008333333333333334,keep,\n"
                    "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7"
                    ",2026-12-07T12:00:20+00:00,2,08a1cc226c5b15774605aa408404bac4392"
                    "ac9a6f68d152387fe4b90ff15d3f0,1,40bdc12af0786ef60b83a5c176d17f0c"
                    "6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aa"
                    "ef96cb520,unhealthy,missing_pay_rate,28.571428571428573,11,0.001"
                    "6666666666666668,review_rollback,1\n"
                    "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e"
                    ",2026-12-07T12:00:23+00:00,3,998dd69e8f4a9de9b3d58792ea265ac9dd5"
                    "f7d05705d5749cab86c7ab28f5e9b,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.002"
                    "5,review_rollback,1\n"
                    "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a"
                    ",2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b6207813d"
                    "088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.0033333333333333335,keep,\n"
                    "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae"
                    ",2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbeed"
                    "58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0c"
                    "6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aa"
                    "ef96cb520,unhealthy,missing_pay_rate,28.571428571428573,11,0.004"
                    "166666666666667,review_rollback,4\n"
                    "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
                    ",2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    ",review_rollback,4\n"
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                    ",2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    "555555555555556,review_rollback,4\n"
                ),
                "json": {
                    "characters": 6915,
                    "sha256": "4dd2749d8176b21066c8cd26b2238872d9b188c73922c6823d710e3a4a1b8591",
                },
            },
            "everything": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451c"
                    ",2026-12-07T12:00:17+00:00,1,df9153132812e8fe919e1248a81947c264d"
                    "a94b72b586925160768257aac6573,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.0008333333333333334,keep,\n"
                    "c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e7"
                    ",2026-12-07T12:00:20+00:00,2,08a1cc226c5b15774605aa408404bac4392"
                    "ac9a6f68d152387fe4b90ff15d3f0,1,40bdc12af0786ef60b83a5c176d17f0c"
                    "6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aa"
                    "ef96cb520,unhealthy,missing_pay_rate,28.571428571428573,11,0.001"
                    "6666666666666668,review_rollback,1\n"
                    "67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8e"
                    ",2026-12-07T12:00:23+00:00,3,998dd69e8f4a9de9b3d58792ea265ac9dd5"
                    "f7d05705d5749cab86c7ab28f5e9b,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.002"
                    "5,review_rollback,1\n"
                    "58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4a"
                    ",2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b6207813d"
                    "088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed828"
                    "085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc55"
                    "23057a879,healthy,,14.285714285714286,11,0.0033333333333333335,keep,\n"
                    "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae"
                    ",2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbeed"
                    "58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0c"
                    "6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aa"
                    "ef96cb520,unhealthy,missing_pay_rate,28.571428571428573,11,0.004"
                    "166666666666667,review_rollback,4\n"
                    "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
                    ",2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    ",review_rollback,4\n"
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                    ",2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    "555555555555556,review_rollback,4\n"
                ),
                "json": {
                    "characters": 6915,
                    "sha256": "4dd2749d8176b21066c8cd26b2238872d9b188c73922c6823d710e3a4a1b8591",
                },
            },
            "generation_6": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
                    ",2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    ",review_rollback,4\n"
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                    ",2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    "555555555555556,review_rollback,4\n"
                ),
                "json": (
                    '{"total_records":7,"summary":{"assessments":2,"generations":1,"h'
                    'ealthy_assessments":0,"unhealthy_assessments":2,"healthy_to_unhe'
                    'althy":0,"unhealthy_to_healthy":0,"rollback_reviews":2,"first_ch'
                    'ecked_at_utc":"2026-12-07T12:00:32+00:00","last_checked_at_utc":'
                    '"2026-12-07T12:00:34+00:00","missing_pay_change_pp":0.0},"by_gen'
                    'eration":[{"generation":6,"vintage":{"model_version":1,"registry'
                    '_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","source_sha2'
                    '56":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828f'
                    'f2bfc"},"assessments":2,"unhealthy_assessments":2,"first_checked'
                    '_at_utc":"2026-12-07T12:00:32+00:00","last_checked_at_utc":"2026'
                    '-12-07T12:00:34+00:00","latest_status":"unhealthy","missing_pay_'
                    'change_pp":0.0}],"samples":[{"record_sha256":"6ef19dffeaaa39154b'
                    'c97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3","checked_at_utc"'
                    ':"2026-12-07T12:00:32+00:00","generation":6,"event_sha256":"14aa'
                    '6cca79c898fe417756bf5db72938c545ebcc739a13cec68b2c8bf098c370","v'
                    'intage":{"model_version":1,"registry_commit":"e07ee6e594cc014195'
                    '9e144a514a783b73b3b018","source_sha256":"58b73953159a0b8bf091217'
                    '6dde01b65be52143d5940aa73dca8260828ff2bfc"},"status":"unhealthy"'
                    ',"failed_checks":["missing_pay_rate"],"missing_pay_percent":42.8'
                    '57142857142854,"source_age_days":11,"refresh_age_hours":0.005,"a'
                    'dvice":"review_rollback","rollback_to_generation":4},{"record_sh'
                    'a256":"b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6'
                    'd2a668b","checked_at_utc":"2026-12-07T12:00:34+00:00","generatio'
                    'n":6,"event_sha256":"14aa6cca79c898fe417756bf5db72938c545ebcc739'
                    'a13cec68b2c8bf098c370","vintage":{"model_version":1,"registry_co'
                    'mmit":"e07ee6e594cc0141959e144a514a783b73b3b018","source_sha256"'
                    ':"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2b'
                    'fc"},"status":"unhealthy","failed_checks":["missing_pay_rate"],"'
                    'missing_pay_percent":42.857142857142854,"source_age_days":11,"re'
                    'fresh_age_hours":0.005555555555555556,"advice":"review_rollback"'
                    ',"rollback_to_generation":4}]}'
                ),
            },
            "generation_6_last_1": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                    ",2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    "555555555555556,review_rollback,4\n"
                ),
                "json": (
                    '{"total_records":7,"summary":{"assessments":1,"generations":1,"h'
                    'ealthy_assessments":0,"unhealthy_assessments":1,"healthy_to_unhe'
                    'althy":0,"unhealthy_to_healthy":0,"rollback_reviews":1,"first_ch'
                    'ecked_at_utc":"2026-12-07T12:00:34+00:00","last_checked_at_utc":'
                    '"2026-12-07T12:00:34+00:00","missing_pay_change_pp":0.0},"by_gen'
                    'eration":[{"generation":6,"vintage":{"model_version":1,"registry'
                    '_commit":"e07ee6e594cc0141959e144a514a783b73b3b018","source_sha2'
                    '56":"58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260828f'
                    'f2bfc"},"assessments":1,"unhealthy_assessments":1,"first_checked'
                    '_at_utc":"2026-12-07T12:00:34+00:00","last_checked_at_utc":"2026'
                    '-12-07T12:00:34+00:00","latest_status":"unhealthy","missing_pay_'
                    'change_pp":0.0}],"samples":[{"record_sha256":"b6cd25df0e94f38a33'
                    'f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b","checked_at_utc"'
                    ':"2026-12-07T12:00:34+00:00","generation":6,"event_sha256":"14aa'
                    '6cca79c898fe417756bf5db72938c545ebcc739a13cec68b2c8bf098c370","v'
                    'intage":{"model_version":1,"registry_commit":"e07ee6e594cc014195'
                    '9e144a514a783b73b3b018","source_sha256":"58b73953159a0b8bf091217'
                    '6dde01b65be52143d5940aa73dca8260828ff2bfc"},"status":"unhealthy"'
                    ',"failed_checks":["missing_pay_rate"],"missing_pay_percent":42.8'
                    '57142857142854,"source_age_days":11,"refresh_age_hours":0.005555'
                    '555555555556,"advice":"review_rollback","rollback_to_generation":4}]}'
                ),
            },
            "generation_7": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                ),
                "json": (
                    '{"total_records":7,"summary":{"assessments":0,"generations":0,"h'
                    'ealthy_assessments":0,"unhealthy_assessments":0,"healthy_to_unhe'
                    'althy":0,"unhealthy_to_healthy":0,"rollback_reviews":0,"first_ch'
                    'ecked_at_utc":null,"last_checked_at_utc":null,"missing_pay_chang'
                    'e_pp":null},"by_generation":[],"samples":[]}'
                ),
            },
            "generation_zero": "ReleaseHistoryError: generation filter must be a positive integer",
            "last_1001": "ReleaseHistoryError: last must be an integer from 1 to 1000",
            "last_3": {
                "csv": (
                    "record_sha256,checked_at_utc,generation,event_sha256,model_versi"
                    "on,registry_commit,source_sha256,status,failed_checks,missing_pa"
                    "y_percent,source_age_days,refresh_age_hours,advice,rollback_to_g"
                    "eneration\n"
                    "6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae"
                    ",2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbeed"
                    "58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0c"
                    "6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29aa"
                    "ef96cb520,unhealthy,missing_pay_rate,28.571428571428573,11,0.004"
                    "166666666666667,review_rollback,4\n"
                    "6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a3"
                    ",2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    ",review_rollback,4\n"
                    "b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b"
                    ",2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c54"
                    "5ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783b"
                    "73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca8260"
                    "828ff2bfc,unhealthy,missing_pay_rate,42.857142857142854,11,0.005"
                    "555555555555556,review_rollback,4\n"
                ),
                "json": (
                    '{"total_records":7,"summary":{"assessments":3,"generations":2,"h'
                    'ealthy_assessments":0,"unhealthy_assessments":3,"healthy_to_unhe'
                    'althy":0,"unhealthy_to_healthy":0,"rollback_reviews":3,"first_ch'
                    'ecked_at_utc":"2026-12-07T12:00:29+00:00","last_checked_at_utc":'
                    '"2026-12-07T12:00:34+00:00","missing_pay_change_pp":14.285714},"'
                    'by_generation":[{"generation":5,"vintage":{"model_version":1,"re'
                    'gistry_commit":"40bdc12af0786ef60b83a5c176d17f0c6004eddd","sourc'
                    'e_sha256":"fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29'
                    'aaef96cb520"},"assessments":1,"unhealthy_assessments":1,"first_c'
                    'hecked_at_utc":"2026-12-07T12:00:29+00:00","last_checked_at_utc"'
                    ':"2026-12-07T12:00:29+00:00","latest_status":"unhealthy","missin'
                    'g_pay_change_pp":0.0},{"generation":6,"vintage":{"model_version"'
                    ':1,"registry_commit":"e07ee6e594cc0141959e144a514a783b73b3b018",'
                    '"source_sha256":"58b73953159a0b8bf0912176dde01b65be52143d5940aa7'
                    '3dca8260828ff2bfc"},"assessments":2,"unhealthy_assessments":2,"f'
                    'irst_checked_at_utc":"2026-12-07T12:00:32+00:00","last_checked_a'
                    't_utc":"2026-12-07T12:00:34+00:00","latest_status":"unhealthy","'
                    'missing_pay_change_pp":0.0}],"samples":[{"record_sha256":"6166a1'
                    '69db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653cae","che'
                    'cked_at_utc":"2026-12-07T12:00:29+00:00","generation":5,"event_s'
                    'ha256":"2c57f3991f8659116692cb84e0d498cbeed58c21ae5f53e891c076c1'
                    '56c81a8d","vintage":{"model_version":1,"registry_commit":"40bdc1'
                    '2af0786ef60b83a5c176d17f0c6004eddd","source_sha256":"fb7849ca0ec'
                    '2048d3f1c304c7ea095708165286d1646845fd8d29aaef96cb520"},"status"'
                    ':"unhealthy","failed_checks":["missing_pay_rate"],"missing_pay_p'
                    'ercent":28.571428571428573,"source_age_days":11,"refresh_age_hou'
                    'rs":0.004166666666666667,"advice":"review_rollback","rollback_to'
                    '_generation":4},{"record_sha256":"6ef19dffeaaa39154bc97ce11f62f9'
                    'd6315a76b5175b4487bdcf1922df84a1a3","checked_at_utc":"2026-12-07'
                    'T12:00:32+00:00","generation":6,"event_sha256":"14aa6cca79c898fe'
                    '417756bf5db72938c545ebcc739a13cec68b2c8bf098c370","vintage":{"mo'
                    'del_version":1,"registry_commit":"e07ee6e594cc0141959e144a514a78'
                    '3b73b3b018","source_sha256":"58b73953159a0b8bf0912176dde01b65be5'
                    '2143d5940aa73dca8260828ff2bfc"},"status":"unhealthy","failed_che'
                    'cks":["missing_pay_rate"],"missing_pay_percent":42.8571428571428'
                    '54,"source_age_days":11,"refresh_age_hours":0.005,"advice":"revi'
                    'ew_rollback","rollback_to_generation":4},{"record_sha256":"b6cd2'
                    '5df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668b","ch'
                    'ecked_at_utc":"2026-12-07T12:00:34+00:00","generation":6,"event_'
                    'sha256":"14aa6cca79c898fe417756bf5db72938c545ebcc739a13cec68b2c8'
                    'bf098c370","vintage":{"model_version":1,"registry_commit":"e07ee'
                    '6e594cc0141959e144a514a783b73b3b018","source_sha256":"58b7395315'
                    '9a0b8bf0912176dde01b65be52143d5940aa73dca8260828ff2bfc"},"status'
                    '":"unhealthy","failed_checks":["missing_pay_rate"],"missing_pay_'
                    'percent":42.857142857142854,"source_age_days":11,"refresh_age_ho'
                    'urs":0.005555555555555556,"advice":"review_rollback","rollback_t'
                    'o_generation":4}]}'
                ),
            },
            "last_true": "ReleaseHistoryError: last must be an integer from 1 to 1000",
            "last_zero": "ReleaseHistoryError: last must be an integer from 1 to 1000",
        },
    },
    "policy": {
        "bad_gate_files": {
            "array": "AlertComparisonGateError: comparison gate must be a JSON object",
            "duplicate": "AlertComparisonGateError: duplicate comparison gate key: name",
            "empty_gate": (
                "AlertComparisonGateError: configure a maximum budget or min_evaluated above 1"
            ),
            "false_budget": (
                "AlertComparisonGateError: max_alert_added must be an integer from 0 to 1000"
            ),
            "infinity": (
                "AlertComparisonGateError: invalid non-finite comparison gate number: Infinity"
            ),
            "nan": "AlertComparisonGateError: invalid non-finite comparison gate number: NaN",
            "no_name": "AlertComparisonGateError: missing comparison gate fields: name",
            "not_json": "AlertComparisonGateError: comparison gate must contain valid UTF-8 JSON",
            "unknown": "AlertComparisonGateError: unknown comparison gate fields: unexpected",
        },
        "bad_policy_files": {
            "age_infinity": "AlertPolicyError: invalid non-finite JSON number: Infinity",
            "age_nan": "AlertPolicyError: invalid non-finite JSON number: NaN",
            "age_text": (
                "AlertPolicyError: max_assessment_age_hours requires a finite non-negative number"
            ),
            "age_true": (
                "AlertPolicyError: max_assessment_age_hours requires a finite non-negative number"
            ),
            "array": "AlertPolicyError: alert policy must be a JSON object",
            "bad_name": "AlertPolicyError: policy name must be a lowercase, hyphenated identifier",
            "drift_overflow": (
                "AlertPolicyError: max_cumulative_missing_pay_drift_pp requires "
                "a finite non-negative number"
            ),
            "duplicate": "AlertPolicyError: duplicate alert policy key: name",
            "increase_101": "AlertPolicyError: max_missing_pay_increase_pp cannot exceed 100",
            "increase_negative": (
                "AlertPolicyError: max_missing_pay_increase_pp requires a finite "
                "non-negative number"
            ),
            "last_1001": "AlertPolicyError: last must be an integer from 1 to 1000",
            "last_true": "AlertPolicyError: last must be an integer from 1 to 1000",
            "last_zero": "AlertPolicyError: last must be an integer from 1 to 1000",
            "no_name": "AlertPolicyError: missing alert policy fields: name",
            "no_version": "AlertPolicyError: missing alert policy fields: schema_version",
            "not_json": "AlertPolicyError: alert policy must contain valid UTF-8 JSON",
            "share_101": "AlertPolicyError: max_unhealthy_share_percent cannot exceed 100",
            "streak_zero": "AlertPolicyError: alert_after_unhealthy must be a positive integer",
            "unknown": "AlertPolicyError: unknown alert policy fields: max_missing_rate",
            "version_2": "AlertPolicyError: unsupported alert policy schema_version; expected 1",
            "version_true": (
                "AlertPolicyError: unsupported alert policy schema_version; expected 1"
            ),
        },
        "constructed_gates": {
            "added_negative": (
                "AlertComparisonGateError: max_alert_added must be an integer from 0 to 1000"
            ),
            "added_true": (
                "AlertComparisonGateError: max_alert_added must be an integer from 0 to 1000"
            ),
            "changed_text": (
                "AlertComparisonGateError: max_status_changed must be an integer from 0 to 1000"
            ),
            "default": (
                "AlertComparisonGateError: configure a maximum budget or min_evaluated above 1"
            ),
            "empty_name": (
                "AlertComparisonGateError: comparison gate name must be lowercase and hyphenated"
            ),
            "evaluated_1001": (
                "AlertComparisonGateError: min_evaluated must be an integer from 1 to 1000"
            ),
            "evaluated_true": (
                "AlertComparisonGateError: min_evaluated must be an integer from 1 to 1000"
            ),
            "evaluated_zero": (
                "AlertComparisonGateError: min_evaluated must be an integer from 1 to 1000"
            ),
            "review_rules": {
                "sha256": "57907b693fb7c9d3c379b83acd3d0b8d90589f23bf7d447055c2cc049c66fcca",
                "value": {
                    "max_alert_added": 3,
                    "max_alert_to_unavailable": 0,
                    "max_became_unavailable": 0,
                    "max_status_changed": 3,
                    "min_evaluated": 4,
                    "name": "review-rules",
                    "schema_version": 1,
                },
            },
            "to_unavailable_float": (
                "AlertComparisonGateError: max_alert_to_unavailable must be an "
                "integer from 0 to 1000"
            ),
            "unavailable_1001": (
                "AlertComparisonGateError: max_became_unavailable must be an integer from 0 to 1000"
            ),
            "upper_name": (
                "AlertComparisonGateError: comparison gate name must be lowercase and hyphenated"
            ),
            "version_2": (
                "AlertComparisonGateError: unsupported comparison gate schema_version; expected 1"
            ),
            "version_true": (
                "AlertComparisonGateError: unsupported comparison gate schema_version; expected 1"
            ),
        },
        "constructed_policies": {
            "float_last": "AlertPolicyError: last must be an integer from 1 to 1000",
            "name_digit_first": (
                "AlertPolicyError: policy name must be a lowercase, hyphenated identifier"
            ),
            "name_too_long": (
                "AlertPolicyError: policy name must be a lowercase, hyphenated identifier"
            ),
            "named": {
                "sha256": "2444ce46f8c50a040475a5102635174d2fd35e6d3ea35ee920937377d179bb0e",
                "value": {
                    "alert_after_unhealthy": None,
                    "last": 50,
                    "max_assessment_age_hours": None,
                    "max_cumulative_missing_pay_drift_pp": None,
                    "max_missing_pay_increase_pp": None,
                    "max_unhealthy_share_percent": None,
                    "name": "a-b-1",
                    "schema_version": 1,
                },
            },
            "version_float": (
                "AlertPolicyError: unsupported alert policy schema_version; expected 1"
            ),
        },
        "default_policy": {
            "sha256": "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644",
            "value": {
                "alert_after_unhealthy": None,
                "last": 50,
                "max_assessment_age_hours": None,
                "max_cumulative_missing_pay_drift_pp": None,
                "max_missing_pay_increase_pp": None,
                "max_unhealthy_share_percent": None,
                "name": "cli",
                "schema_version": 1,
            },
        },
        "gate_files": {
            "budget_only": {
                "sha256": "a2ea886f937e1ba0050866a4b9497883d835541b98fde10dfef84a95f2b4a879",
                "value": {
                    "max_alert_added": None,
                    "max_alert_to_unavailable": None,
                    "max_became_unavailable": None,
                    "max_status_changed": 0,
                    "min_evaluated": 1,
                    "name": "budget",
                    "schema_version": 1,
                },
            },
            "evaluated_only": {
                "sha256": "6bf8feb5036dbc583d07de33bf6479a0c29a10832cb4b1f28a0971c6ccb2691b",
                "value": {
                    "max_alert_added": None,
                    "max_alert_to_unavailable": None,
                    "max_became_unavailable": None,
                    "max_status_changed": None,
                    "min_evaluated": 2,
                    "name": "evidence",
                    "schema_version": 1,
                },
            },
            "example": {
                "sha256": "b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45aaa4",
                "value": {
                    "max_alert_added": 3,
                    "max_alert_to_unavailable": 0,
                    "max_became_unavailable": 0,
                    "max_status_changed": 5,
                    "min_evaluated": 10,
                    "name": "candidate-rollout-review",
                    "schema_version": 1,
                },
            },
            "example_compact_reordered": {
                "sha256": "b3ef0e56ca908eda330cda09b1623d89b29b090746411fd631c9113b0b45aaa4",
                "value": {
                    "max_alert_added": 3,
                    "max_alert_to_unavailable": 0,
                    "max_became_unavailable": 0,
                    "max_status_changed": 5,
                    "min_evaluated": 10,
                    "name": "candidate-rollout-review",
                    "schema_version": 1,
                },
            },
        },
        "overrides": {
            "every": {
                "sha256": "0d6e55d7284c4b6ca5d95e66f9442be97fab0f4891d1738af96e7325eed614aa",
                "value": {
                    "alert_after_unhealthy": 1,
                    "last": 3,
                    "max_assessment_age_hours": 0.5,
                    "max_cumulative_missing_pay_drift_pp": 0.25,
                    "max_missing_pay_increase_pp": 0,
                    "max_unhealthy_share_percent": 100,
                    "name": "ons-pay-quality-example",
                    "schema_version": 1,
                },
            },
            "last": {
                "sha256": "c70458a7966938b3c46efbf4c0963c58d0b6bdd04730bfab6a7839d63ca3b5cf",
                "value": {
                    "alert_after_unhealthy": 3,
                    "last": 7,
                    "max_assessment_age_hours": 36,
                    "max_cumulative_missing_pay_drift_pp": 8,
                    "max_missing_pay_increase_pp": 3,
                    "max_unhealthy_share_percent": 50,
                    "name": "ons-pay-quality-example",
                    "schema_version": 1,
                },
            },
            "last_zero": "AlertPolicyError: last must be an integer from 1 to 1000",
            "nan_drift": (
                "AlertPolicyError: max_cumulative_missing_pay_drift_pp requires "
                "a finite non-negative number"
            ),
            "negative_age": (
                "AlertPolicyError: max_assessment_age_hours requires a finite non-negative number"
            ),
            "none": {
                "sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b",
                "value": {
                    "alert_after_unhealthy": 3,
                    "last": 50,
                    "max_assessment_age_hours": 36,
                    "max_cumulative_missing_pay_drift_pp": 8,
                    "max_missing_pay_increase_pp": 3,
                    "max_unhealthy_share_percent": 50,
                    "name": "ons-pay-quality-example",
                    "schema_version": 1,
                },
            },
            "share_above_100": "AlertPolicyError: max_unhealthy_share_percent cannot exceed 100",
            "streak_false": "AlertPolicyError: alert_after_unhealthy must be a positive integer",
        },
        "policy_files": {
            "candidate": {
                "sha256": "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97",
                "value": {
                    "alert_after_unhealthy": 2,
                    "last": 20,
                    "max_assessment_age_hours": 24,
                    "max_cumulative_missing_pay_drift_pp": 5,
                    "max_missing_pay_increase_pp": 2,
                    "max_unhealthy_share_percent": 40,
                    "name": "ons-pay-quality-sensitive",
                    "schema_version": 1,
                },
            },
            "example": {
                "sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b",
                "value": {
                    "alert_after_unhealthy": 3,
                    "last": 50,
                    "max_assessment_age_hours": 36,
                    "max_cumulative_missing_pay_drift_pp": 8,
                    "max_missing_pay_increase_pp": 3,
                    "max_unhealthy_share_percent": 50,
                    "name": "ons-pay-quality-example",
                    "schema_version": 1,
                },
            },
            "example_compact_reordered": {
                "sha256": "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b",
                "value": {
                    "alert_after_unhealthy": 3,
                    "last": 50,
                    "max_assessment_age_hours": 36,
                    "max_cumulative_missing_pay_drift_pp": 8,
                    "max_missing_pay_increase_pp": 3,
                    "max_unhealthy_share_percent": 50,
                    "name": "ons-pay-quality-example",
                    "schema_version": 1,
                },
            },
            "minimal": {
                "sha256": "b15a6155663fd2d2207bbb3cfdbf85bbbce9caf46cc575c17d66d1975dd8faf0",
                "value": {
                    "alert_after_unhealthy": None,
                    "last": 50,
                    "max_assessment_age_hours": None,
                    "max_cumulative_missing_pay_drift_pp": None,
                    "max_missing_pay_increase_pp": None,
                    "max_unhealthy_share_percent": None,
                    "name": "minimal",
                    "schema_version": 1,
                },
            },
        },
        "unreadable_gate_files": {
            "latin_1": "AlertComparisonGateError: comparison gate must contain valid UTF-8 JSON",
            "missing": (
                "AlertComparisonGateError: cannot read comparison gate file: "
                "<scratch>/missing-gate.json"
            ),
            "oversized": "AlertComparisonGateError: comparison gate file exceeds 64 KiB",
        },
        "unreadable_policy_files": {
            "directory": "AlertPolicyError: cannot read alert policy file: <scratch>",
            "latin_1": "AlertPolicyError: alert policy must contain valid UTF-8 JSON",
            "missing": "AlertPolicyError: cannot read alert policy file: <scratch>/missing.json",
            "oversized": "AlertPolicyError: alert policy file exceeds 64 KiB",
        },
    },
    "replay": {
        "candidate": {
            "csv": (
                "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                "56,model_version,registry_commit,source_sha256,recorded_health_s"
                "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                "ble_policies,active_assessment_state,assessment_age_hours_state,"
                "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451"
                "c,2026-12-07T12:00:17+00:00,1,df9153132812e8fe919e1248a81947c264"
                "da94b72b586925160768257aac6573,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,unavailable,1,,missing_pay_increase_pp;cumula"
                "tive_missing_pay_drift_pp,pass,pass,pass,pass,unavailable,unavai"
                "lable\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e"
                "7,2026-12-07T12:00:20+00:00,2,08a1cc226c5b15774605aa408404bac439"
                "2ac9a6f68d152387fe4b90ff15d3f0,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,2,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8"
                "e,2026-12-07T12:00:23+00:00,3,998dd69e8f4a9de9b3d58792ea265ac9dd"
                "5f7d05705d5749cab86c7ab28f5e9b,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,3,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4"
                "a,2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b6207813"
                "d088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,alert,4,cumulative_missing_pay_drift_pp,,pass"
                ",pass,pass,pass,pass,alert\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653ca"
                "e,2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbee"
                "d58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,5,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a"
                "3,2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,6,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "00da2f58e1bfb47633f8a3af4ab34669421d1767dbf568feb5f6963ce3f80b97"
                ",b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668"
                "b,2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,7,consecutive_unhealthy;unhealthy_sha"
                "re_percent;missing_pay_increase_pp;cumulative_missing_pay_drift_"
                "pp,,pass,pass,alert,alert,alert,alert\n"
            ),
            "json": {
                "characters": 10010,
                "sha256": "cec682f1eef1b6b7cec3c7a783ab487e52f1088e0a637e5f5ad92626d4954da8",
            },
        },
        "candidate_window_2": {
            "csv": (
                "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                "56,model_version,registry_commit,source_sha256,recorded_health_s"
                "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                "ble_policies,active_assessment_state,assessment_age_hours_state,"
                "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451"
                "c,2026-12-07T12:00:17+00:00,1,df9153132812e8fe919e1248a81947c264"
                "da94b72b586925160768257aac6573,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,unavailable,1,,missing_pay_increase_pp;cumula"
                "tive_missing_pay_drift_pp,pass,pass,pass,pass,unavailable,unavai"
                "lable\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e"
                "7,2026-12-07T12:00:20+00:00,2,08a1cc226c5b15774605aa408404bac439"
                "2ac9a6f68d152387fe4b90ff15d3f0,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,2,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8"
                "e,2026-12-07T12:00:23+00:00,3,998dd69e8f4a9de9b3d58792ea265ac9dd"
                "5f7d05705d5749cab86c7ab28f5e9b,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,2,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4"
                "a,2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b6207813"
                "d088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,ok,2,,,pass,pass,pass,pass,pass,pass\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653ca"
                "e,2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbee"
                "d58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,2,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a"
                "3,2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,2,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "ba22d99fe793ae0f07a78e0f3ffe6f61d7f3d837a53ff14dc6e0cff49782f303"
                ",b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668"
                "b,2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,2,consecutive_unhealthy;unhealthy_sha"
                "re_percent,missing_pay_increase_pp;cumulative_missing_pay_drift_"
                "pp,pass,pass,alert,alert,unavailable,unavailable\n"
            ),
            "json": {
                "characters": 10053,
                "sha256": "2a9be8930218dd3838f95a92c072538cad8936ca7d406ef39e519086c123c895",
            },
        },
        "default": {
            "csv": (
                "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                "56,model_version,registry_commit,source_sha256,recorded_health_s"
                "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                "ble_policies,active_assessment_state,assessment_age_hours_state,"
                "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451"
                "c,2026-12-07T12:00:17+00:00,1,df9153132812e8fe919e1248a81947c264"
                "da94b72b586925160768257aac6573,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,ok,1,,,pass,skipped,skipped,skipped,skipped,s"
                "kipped\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e"
                "7,2026-12-07T12:00:20+00:00,2,08a1cc226c5b15774605aa408404bac439"
                "2ac9a6f68d152387fe4b90ff15d3f0,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,ok,2,,,pass,skipped,skipped,skipped,skipped"
                ",skipped\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8"
                "e,2026-12-07T12:00:23+00:00,3,998dd69e8f4a9de9b3d58792ea265ac9dd"
                "5f7d05705d5749cab86c7ab28f5e9b,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,ok,3,,,pass,skipped,skipped,skipped,skipped"
                ",skipped\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4"
                "a,2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b6207813"
                "d088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,ok,4,,,pass,skipped,skipped,skipped,skipped,s"
                "kipped\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653ca"
                "e,2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbee"
                "d58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,ok,5,,,pass,skipped,skipped,skipped,skipped"
                ",skipped\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a"
                "3,2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,ok,6,,,pass,skipped,skipped,skipped,skipped"
                ",skipped\n"
                "d00e4f71b9774c5b75f21b1443f9a008ce811e4b10ba01de69b351a157f68644"
                ",b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668"
                "b,2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,ok,7,,,pass,skipped,skipped,skipped,skipped"
                ",skipped\n"
            ),
            "json": {
                "characters": 9054,
                "sha256": "a32b455149a6f8d909b24bee9c5b310077063bca1c727180c602a3abb64783c3",
            },
        },
        "example": {
            "csv": (
                "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                "56,model_version,registry_commit,source_sha256,recorded_health_s"
                "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                "ble_policies,active_assessment_state,assessment_age_hours_state,"
                "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",dba52a8ef40be7d445576f8958f227cb63d6fd4fff4b83fe758ccaa03fcc451"
                "c,2026-12-07T12:00:17+00:00,1,df9153132812e8fe919e1248a81947c264"
                "da94b72b586925160768257aac6573,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,unavailable,1,,missing_pay_increase_pp;cumula"
                "tive_missing_pay_drift_pp,pass,pass,pass,pass,unavailable,unavai"
                "lable\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",c065688a15463637dc714c7568f8db697c3df26084847d37bac72e844834a2e"
                "7,2026-12-07T12:00:20+00:00,2,08a1cc226c5b15774605aa408404bac439"
                "2ac9a6f68d152387fe4b90ff15d3f0,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,2,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",67752e0e3c0cbb5cef00a64795f4935ec4e3dfd6a79b35c92d8e1b3b822c0b8"
                "e,2026-12-07T12:00:23+00:00,3,998dd69e8f4a9de9b3d58792ea265ac9dd"
                "5f7d05705d5749cab86c7ab28f5e9b,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,3,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",58fef8012b4feddd22ee5afc86d38509b9a37565772f39c0b6526314a9895e4"
                "a,2026-12-07T12:00:26+00:00,4,e180c4f3e79b415e26f9ad4542b6207813"
                "d088e07670e8423f582df9b07d3615,1,38c66b4c32273b1e31bde099df5ed82"
                "8085b084e,e35cd19acb267c9b9d941a567da1742efdf4394b1dde0778bc9fc5"
                "523057a879,healthy,alert,4,cumulative_missing_pay_drift_pp,,pass"
                ",pass,pass,pass,pass,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653ca"
                "e,2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbee"
                "d58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,5,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a"
                "3,2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,6,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668"
                "b,2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,7,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
            ),
            "json": {
                "characters": 10007,
                "sha256": "7601eb638bf64d41af00375555715525b849b2045f989887d9efbd0a4001235e",
            },
        },
        "example_last_3": {
            "csv": (
                "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                "56,model_version,registry_commit,source_sha256,recorded_health_s"
                "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                "ble_policies,active_assessment_state,assessment_age_hours_state,"
                "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",6166a169db88c7edd69d5e8a99b523c627568adf04fcdb71691e596ffd653ca"
                "e,2026-12-07T12:00:29+00:00,5,2c57f3991f8659116692cb84e0d498cbee"
                "d58c21ae5f53e891c076c156c81a8d,1,40bdc12af0786ef60b83a5c176d17f0"
                "c6004eddd,fb7849ca0ec2048d3f1c304c7ea095708165286d1646845fd8d29a"
                "aef96cb520,unhealthy,alert,5,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",6ef19dffeaaa39154bc97ce11f62f9d6315a76b5175b4487bdcf1922df84a1a"
                "3,2026-12-07T12:00:32+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,6,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
                "2aeb20c7e50a3d3a66f9d64a54aaf1a290288b620894116fd49f1da1fa7bca5b"
                ",b6cd25df0e94f38a33f6b066ed6a84019ecb6c901affb5cfd7a4bb5e6d2a668"
                "b,2026-12-07T12:00:34+00:00,6,14aa6cca79c898fe417756bf5db72938c5"
                "45ebcc739a13cec68b2c8bf098c370,1,e07ee6e594cc0141959e144a514a783"
                "b73b3b018,58b73953159a0b8bf0912176dde01b65be52143d5940aa73dca826"
                "0828ff2bfc,unhealthy,alert,7,unhealthy_share_percent;missing_pay"
                "_increase_pp;cumulative_missing_pay_drift_pp,,pass,pass,pass,ale"
                "rt,alert,alert\n"
            ),
            "json": {
                "characters": 4564,
                "sha256": "b3a88a67bb056127e1d50c8acaed931c2a2c2435adf6226827623bf3143e4162",
            },
        },
        "no_release": {
            "csv": (
                "policy_sha256,record_sha256,checked_at_utc,generation,event_sha2"
                "56,model_version,registry_commit,source_sha256,recorded_health_s"
                "tatus,alert_status,window_assessments,alerting_policies,unavaila"
                "ble_policies,active_assessment_state,assessment_age_hours_state,"
                "consecutive_unhealthy_state,unhealthy_share_percent_state,missin"
                "g_pay_increase_pp_state,cumulative_missing_pay_drift_pp_state\n"
            ),
            "json": (
                '{"total_records":0,"replay_last":50,"policy":{"schema_version":1'
                ',"name":"cli","last":50,"max_assessment_age_hours":null,"alert_a'
                'fter_unhealthy":null,"max_unhealthy_share_percent":null,"max_mis'
                'sing_pay_increase_pp":null,"max_cumulative_missing_pay_drift_pp"'
                ':null},"policy_sha256":"d00e4f71b9774c5b75f21b1443f9a008ce811e4b'
                '10ba01de69b351a157f68644","summary":{"evaluated":0,"ok":0,"alert'
                '":0,"unavailable":0,"first_checked_at_utc":null,"last_checked_at'
                '_utc":null},"points":[]}'
            ),
        },
        "replay_last_1001": "HistoryAlertError: replay_last must be an integer from 1 to 1000",
        "replay_last_float": "HistoryAlertError: replay_last must be an integer from 1 to 1000",
        "replay_last_true": "HistoryAlertError: replay_last must be an integer from 1 to 1000",
        "replay_last_zero": "HistoryAlertError: replay_last must be an integer from 1 to 1000",
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    modules = SimpleNamespace(
        curation=curation,
        catalog=catalog,
        refresh=refresh,
        handoff=handoff,
        monitor=monitor,
        release_store=release_store,
        release_health=release_health,
        release_history=release_history,
        alert_policy=alert_policy,
        history_alerts=history_alerts,
        history_replay=history_replay,
        alert_comparison=alert_comparison,
        alert_comparison_gate=alert_comparison_gate,
        release_cli=release_cli,
        LocalBlobStore=LocalBlobStore,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
