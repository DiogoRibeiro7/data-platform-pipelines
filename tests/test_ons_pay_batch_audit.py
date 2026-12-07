"""Audit records shared by the ONS pay monitors keep their old import paths."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from data_platform_pipelines.ons_pay.monitoring import batch_audit as records
from data_platform_pipelines.ons_pay.monitoring import monitor as monitor
from data_platform_pipelines.ons_pay.monitoring import transform_audits as audits


def test_monitor_and_transform_reader_share_one_record_and_error_type() -> None:
    assert monitor.MonitorError is records.MonitorError is audits.MonitorError
    assert monitor.BatchAudit is monitor.RefreshAudit is records.BatchAudit is audits.BatchAudit
    assert monitor.BatchStatus is records.BatchStatus
    assert monitor._aware_utc is audits._aware_utc is records.aware_utc


def test_timestamps_must_carry_a_timezone() -> None:
    assert records.aware_utc("2026-01-02T03:04:05Z") == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    for value, message in (
        (None, "refresh audit timestamp must be ISO text"),
        ("not a time", "invalid refresh audit timestamp"),
        ("2026-01-02T03:04:05", "refresh audit timestamp must carry a timezone"),
    ):
        with pytest.raises(records.MonitorError, match=f"^{message}$"):
            records.aware_utc(value)
