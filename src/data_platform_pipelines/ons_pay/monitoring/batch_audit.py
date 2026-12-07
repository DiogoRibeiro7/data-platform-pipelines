"""Completed-run audit records shared by the ONS pay refresh and transformation monitors.

The monitor reads refresh audits itself and delegates transformation audits to
:mod:`~data_platform_pipelines.ons_pay.monitoring.transform_audits`. Both readers return
:class:`BatchAudit` records and raise :class:`MonitorError`, which live here so that the
transformation reader does not import the monitor that calls it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from data_platform_pipelines.ons_pay.catalog import VintageKey

BatchStatus = Literal["success", "failed"]


class MonitorError(ValueError):
    """Invalid monitoring configuration or an unreadable refresh-audit log."""


@dataclass(frozen=True, slots=True)
class BatchAudit:
    """Validated completed-run facts shared by refresh and transformation checks."""

    run_id: str
    created_at: datetime
    status: BatchStatus
    completed_vintages: frozenset[VintageKey]


def aware_utc(value: object) -> datetime:
    """Parse an audit's ISO-8601 timestamp, which must carry a timezone, as UTC.

    Raises:
        MonitorError: The value is not text, not ISO-8601, or has no timezone.
    """
    if not isinstance(value, str):
        raise MonitorError("refresh audit timestamp must be ISO text")
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MonitorError("invalid refresh audit timestamp") from exc
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise MonitorError("refresh audit timestamp must carry a timezone")
    return timestamp.astimezone(UTC)
