"""Read-only, exit-code-driven ONS pay operational monitoring CLI."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="data-platform-lab ons-pay-monitor",
        description="Read-only integrity, freshness and audit checks for a pinned ONS vintage.",
    )
    parser.add_argument("--data-root", type=Path, default=Path("../data"))
    parser.add_argument("--registry-commit", required=True, help="Exact 40-hex Git commit")
    parser.add_argument("--source-sha256", required=True, help="Exact 64-hex canonical CSV hash")
    parser.add_argument("--model-version", type=int, choices=(1,), default=1)
    parser.add_argument("--max-source-age-days", type=int, default=None)
    parser.add_argument("--max-refresh-age-hours", type=float, default=None)
    parser.add_argument(
        "--workflow",
        choices=("refresh", "transform"),
        default="refresh",
        help="Audit workflow to assess; default: refresh.",
    )
    parser.add_argument("--max-transform-age-hours", type=float, default=None)
    parser.add_argument("--max-missing-pay-percent", type=float, default=None)
    parser.add_argument("--format", choices=("json", "prometheus"), default="json")
    parser.add_argument(
        "--textfile",
        type=Path,
        help=(
            "Opt-in atomic .prom output for a local textfile collector "
            "(requires --format prometheus)"
        ),
    )
    args = parser.parse_args(argv)
    if args.textfile is not None and args.format != "prometheus":
        parser.error("--textfile requires --format prometheus")
    # Keep the base platform CLI importable without the optional DuckDB extra.
    try:
        from data_platform_pipelines.ons_pay.catalog import VintageKey
        from data_platform_pipelines.ons_pay.monitoring.monitor import (
            MonitorError,
            format_prometheus,
            monitor_ons_pay,
        )
    except ModuleNotFoundError:
        parser.error("install the serving extra first: poetry install --extras serving")
    try:
        report = monitor_ons_pay(
            data_root=args.data_root,
            key=VintageKey(args.model_version, args.registry_commit, args.source_sha256),
            max_source_age_days=args.max_source_age_days,
            max_refresh_age_hours=args.max_refresh_age_hours,
            max_missing_pay_percent=args.max_missing_pay_percent,
            workflow=args.workflow,
            max_transform_age_hours=args.max_transform_age_hours,
        )
    except MonitorError as exc:
        parser.error(str(exc))
    if args.format == "prometheus":
        metrics = format_prometheus(report)
        if args.textfile is not None:
            from data_platform_core.observability.textfile import (
                TextfileExportError,
                write_prometheus_textfile,
            )

            try:
                write_prometheus_textfile(path=args.textfile, metrics=metrics)
            except TextfileExportError as exc:
                parser.error(str(exc))
        print(metrics, end="")
    else:
        print(json.dumps(report.to_dict(), indent=2))
    if report.status != "healthy":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
