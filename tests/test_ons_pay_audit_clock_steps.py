"""Run audits and evidence stay valid when the wall clock steps backwards mid-run.

NTP corrections and WSL host time sync can step the wall clock back between
two readings. Readers reject a run that ends before it starts, so writers
anchor the end at the wall clock and derive the start from elapsed time. A
step between a write and a later read future-dates a record that was just
written, so readers accept timestamps up to a fixed bound ahead of their clock.
"""

from __future__ import annotations

import itertools
import json
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

import pytest
from support.registry_fetch import Response
from test_ons_pay_job_status import _execute, _retime
from test_ons_pay_monitor import _check
from test_ons_pay_refresh_job import _job, _write
from test_ons_pay_transform import _json, _loaded, _transform

from data_platform_pipelines.cli.main import main as platform_main
from data_platform_pipelines.ons_pay import curation as curation
from data_platform_pipelines.ons_pay import refresh as refresh
from data_platform_pipelines.ons_pay import transform as transform
from data_platform_pipelines.ons_pay.catalog import VintageKey
from data_platform_pipelines.ons_pay.monitoring import job_status as status
from data_platform_pipelines.ons_pay.monitoring.batch_audit import MonitorError
from data_platform_pipelines.ons_pay.monitoring.monitor import monitor_ons_pay
from data_platform_pipelines.ons_pay.monitoring.transform_audits import read_transform_audits

_JUST_BEYOND = timedelta(microseconds=1)


def _stepping_back() -> type[datetime]:
    """A wall clock that reads one second earlier on every call."""
    steps = itertools.count()

    class SteppingBack(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
            return datetime.now(tz) - timedelta(seconds=next(steps))  # type: ignore[arg-type]

    return SteppingBack


@contextmanager
def _one_step_back(before_first_read_by: ModuleType, *modules: ModuleType) -> Iterator[None]:
    """Step every patched wall clock back 15 seconds once, just before a module reads it."""
    stepped = False

    def clock(module: ModuleType) -> type[datetime]:
        class OneStepBack(datetime):
            @classmethod
            def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
                nonlocal stepped
                stepped = stepped or module is before_first_read_by
                real = datetime.now(tz)  # type: ignore[arg-type]
                return real - timedelta(seconds=15) if stepped else real

        return OneStepBack

    with ExitStack() as stack:
        for module in modules:
            stack.enter_context(patch.object(module, "datetime", clock(module)))
        yield


def _frozen(instant: datetime) -> type[datetime]:
    """A wall clock that always reads ``instant``."""

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
            return instant

    return Frozen


def _earliest_accepted_read(audit_path: Path) -> datetime:
    """The earliest reader clock at which the audit is no further ahead than the bound."""
    created = datetime.fromisoformat(_json(audit_path)["created_at"])
    return created - curation.FUTURE_TIMESTAMP_TOLERANCE


def _assert_ordered(audit: dict[str, object]) -> None:
    started = datetime.fromisoformat(str(audit["started_at"]))
    created = datetime.fromisoformat(str(audit["created_at"]))
    assert started <= created
    assert audit["duration_seconds"] == (created - started).total_seconds()


@pytest.mark.parametrize("load_only", [False, True])
def test_refresh_audit_stays_valid_when_the_wall_clock_steps_back(
    tmp_path: Path, load_only: bool
) -> None:
    path, document, manifest = _job(tmp_path)
    document["load_only"] = load_only
    _write(path, document)
    with patch.object(refresh, "datetime", _stepping_back()):
        result = _execute(path, [Response(manifest["objects"][0])])
    report = status.inspect_ons_pay_job(job_path=path, now=datetime.now(UTC) + timedelta(minutes=1))
    assert report.status == "success"
    assert report.latest_run is not None and report.latest_run.run_id == result.run_id
    _assert_ordered(_json(result.receipt_path))


def test_transform_audit_and_curation_window_survive_a_wall_clock_step_back(
    tmp_path: Path,
) -> None:
    loaded = _loaded(tmp_path)
    # The step lands after the transformation starts and before curation writes.
    with _one_step_back(curation, transform, curation):
        result = _transform(tmp_path, loaded)
    source = result.sources[0].planned.source
    report = monitor_ons_pay(
        data_root=tmp_path / "transformed",
        key=VintageKey(1, source.registry_commit, source.source_sha256),
        workflow="transform",
        now=datetime.now(UTC) + timedelta(minutes=1),
    )
    assert _check(report, "transform_audit_integrity").state == "pass"
    assert report.latest_vintage_success_run_id == result.run_id
    _assert_ordered(_json(result.receipt_path))


def test_job_status_accepts_audits_up_to_the_future_bound(tmp_path: Path) -> None:
    path, _, manifest = _job(tmp_path)
    result = _execute(path, [Response(manifest["objects"][0])])
    earliest = _earliest_accepted_read(result.receipt_path)
    report = status.inspect_ons_pay_job(job_path=path, now=earliest)
    assert report.status == "success"
    assert report.latest_run is not None and report.latest_run.run_id == result.run_id
    with pytest.raises(status.JobStatusError, match=r"^Invalid job audit timing\.$"):
        status.inspect_ons_pay_job(job_path=path, now=earliest - _JUST_BEYOND)


def test_job_status_cli_still_exits_2_beyond_the_future_bound(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path, _, manifest = _job(tmp_path)
    result = _execute(path, [Response(manifest["objects"][0])])
    beyond = datetime.now(UTC) + curation.FUTURE_TIMESTAMP_TOLERANCE + timedelta(minutes=1)
    _retime(result.receipt_path, beyond)
    with pytest.raises(SystemExit) as caught:
        platform_main(["ons-pay-job-status", "--job", str(path)])
    assert caught.value.code == 2
    captured = capsys.readouterr()
    assert not captured.out and captured.err == "Invalid job audit timing.\n"


def test_refresh_monitor_accepts_audits_up_to_the_future_bound(tmp_path: Path) -> None:
    path, _, manifest = _job(tmp_path)
    result = _execute(path, [Response(manifest["objects"][0])])
    item = result.sources[0]
    key = VintageKey(1, item.registry_commit, item.source_sha256)
    root = result.receipt_path.parent.parent
    earliest = _earliest_accepted_read(result.receipt_path)
    accepted = monitor_ons_pay(data_root=root, key=key, now=earliest)
    assert _check(accepted, "refresh_audit_integrity").state == "pass"
    assert accepted.latest_vintage_success_run_id == result.run_id
    rejected = _check(
        monitor_ons_pay(data_root=root, key=key, now=earliest - _JUST_BEYOND),
        "refresh_audit_integrity",
    )
    assert rejected.state == "fail"
    assert rejected.detail == "Refresh audit is malformed, unsafe, or future-dated"


def test_transform_plan_accepts_load_audits_up_to_the_future_bound(tmp_path: Path) -> None:
    loaded = _loaded(tmp_path)
    earliest = _earliest_accepted_read(loaded.receipt_path)
    with patch.object(transform, "datetime", _frozen(earliest)):
        plan = transform.plan_ons_pay_transform(load_audit=loaded.receipt_path)
    assert plan.load_run_id == loaded.run_id
    with (
        patch.object(transform, "datetime", _frozen(earliest - _JUST_BEYOND)),
        pytest.raises(transform.TransformError, match=r"^Inconsistent load timing\.$"),
    ):
        transform.plan_ons_pay_transform(load_audit=loaded.receipt_path)


def test_transform_audit_reader_accepts_audits_up_to_the_future_bound(tmp_path: Path) -> None:
    result = _transform(tmp_path, _loaded(tmp_path))
    root = tmp_path / "transformed"
    earliest = _earliest_accepted_read(result.receipt_path)
    (audit,) = read_transform_audits(root, earliest)
    assert audit.run_id == result.run_id
    # checked_at feeds only the future-timestamp check, so 1 microsecond decides the outcome.
    with pytest.raises(
        MonitorError, match=r"^cannot verify transformation audits and linked evidence$"
    ):
        read_transform_audits(root, earliest - _JUST_BEYOND)


def _reported_ages(tmp_path: Path, offset: timedelta) -> tuple[float, float, float]:
    """Job-status and monitor ages read ``offset`` after the audit, and the unclamped age."""
    path, _, manifest = _job(tmp_path)
    result = _execute(path, [Response(manifest["objects"][0])])
    item = result.sources[0]
    key = VintageKey(1, item.registry_commit, item.source_sha256)
    now = datetime.fromisoformat(_json(result.receipt_path)["created_at"]) + offset
    job_age = status.inspect_ons_pay_job(job_path=path, now=now).last_success_age_hours
    monitor = monitor_ons_pay(data_root=result.receipt_path.parent.parent, key=key, now=now)
    assert job_age is not None
    return job_age, monitor.metrics["last_vintage_refresh_age_hours"], offset.total_seconds() / 3600


def test_success_inside_the_future_tolerance_reports_age_zero(tmp_path: Path) -> None:
    job_age, monitor_age, unclamped = _reported_ages(tmp_path, -timedelta(minutes=1))
    assert unclamped < 0
    assert json.dumps([job_age, monitor_age]) == "[0.0, 0.0]"


@pytest.mark.parametrize(
    "offset",
    [timedelta(0), timedelta(seconds=1, microseconds=7), timedelta(minutes=90)],
    ids=["same_instant", "just_after", "hours_after"],
)
def test_success_in_the_past_reports_the_unclamped_age(tmp_path: Path, offset: timedelta) -> None:
    job_age, monitor_age, unclamped = _reported_ages(tmp_path, offset)
    # Byte-identical to the age reported before the clamp, including 0.0 at the same instant.
    assert json.dumps([job_age, monitor_age]) == json.dumps([unclamped, unclamped])
