"""The ``data-platform-pipelines`` command: one entry point for every pipeline command.

Each command is a ``(module, function)`` pair, imported only when that command runs, so running
one command never loads another's dependencies (or drivers). Commands keep the names they have in
``data-platform-lab``'s umbrella command. The remaining arguments go to the command unchanged.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from importlib import import_module

CommandHandler = Callable[[list[str] | None], None]

# Each extraction pull request registers its commands under its own heading, so parallel pull
# requests never edit the same lines. Every module named here is a module of this package
# (tests/test_cli.py); the dependency boundary test allows the dynamic import below for that.
_COMMANDS: dict[str, tuple[str, str]] = {
    # P6-1 Foundations
    "postgres-service": ("data_platform_pipelines.serving.postgres_service_cli", "main"),
    "registry-ingest": ("data_platform_pipelines.registry.cli", "main"),
    # P6-2 GDP data path
    "gdp-resilience-gold": ("data_platform_pipelines.gdp_resilience.gold_cli", "main"),
    "gdp-resilience-ingest": ("data_platform_pipelines.gdp_resilience.bronze", "main"),
    "gdp-resilience-silver": ("data_platform_pipelines.gdp_resilience.silver_cli", "main"),
    # P6-3 GDP serving and deploy
    "gdp-resilience-deploy": ("data_platform_pipelines.gdp_resilience.deploy_cli", "main"),
    "gdp-resilience-postgres": ("data_platform_pipelines.gdp_resilience.postgres_cli", "main"),
    "gdp-resilience-serve": ("data_platform_pipelines.gdp_resilience.reader_cli", "main"),
    # P6-4 ONS refresh and monitoring
    "ons-pay-curate": ("data_platform_pipelines.ons_pay.curation_cli", "main"),
    "ons-pay-job-status": ("data_platform_pipelines.ons_pay.monitoring.job_status_cli", "main"),
    "ons-pay-load-verify": (
        "data_platform_pipelines.ons_pay.monitoring.load_verification_cli",
        "main",
    ),
    "ons-pay-monitor": ("data_platform_pipelines.ons_pay.monitoring.monitor_cli", "main"),
    "ons-pay-refresh": ("data_platform_pipelines.ons_pay.refresh_cli", "main"),
    "ons-pay-transform": ("data_platform_pipelines.ons_pay.transform_cli", "main"),
    # P6-5a ONS publication
    "ons-pay-publication-history": ("data_platform_pipelines.ons_pay.publish_evidence_cli", "main"),
    "ons-pay-publication-status": (
        "data_platform_pipelines.ons_pay.monitoring.publication_status_cli",
        "main",
    ),
    "ons-pay-publish": ("data_platform_pipelines.ons_pay.publish_cli", "main"),
    "ons-pay-publish-plan": ("data_platform_pipelines.ons_pay.publish_plan_cli", "main"),
    # P6-5b ONS serving and releases
    "ons-pay-compare": ("data_platform_pipelines.ons_pay.compare_cli", "main"),
    "ons-pay-serve": ("data_platform_pipelines.ons_pay.serving_cli", "main"),
    # P6-6 ONS alerting: ons-pay-release
    "ons-pay-release": ("data_platform_pipelines.ons_pay.release_cli", "main"),
    # P6-7 Promotion: neon-production, ons-pay-postgres
    "neon-production": ("data_platform_pipelines.promotion.neon", "main"),
    "ons-pay-postgres": ("data_platform_pipelines.ons_pay.postgres_cli", "main"),
    # P6-9 Research refresh
    "research-data": ("data_platform_pipelines.archive.cli", "main"),
    "research-refresh": ("data_platform_pipelines.research_refresh.cli", "main"),
    # P6-10 Composed CLI: the provider commands, and the lakehouse's
    "bigquery": ("data_platform_pipelines.cli.composed", "bigquery_main"),
    "config": ("data_platform_pipelines.cli.composed", "config_main"),
    "firestore": ("data_platform_pipelines.cli.composed", "firestore_main"),
    "gcp": ("data_platform_pipelines.cli.composed", "gcp_main"),
    "generic-curate": ("data_platform_pipelines.cli.composed", "generic_curate_main"),
    "mongodb": ("data_platform_pipelines.cli.composed", "mongodb_main"),
    "motherduck": ("data_platform_pipelines.cli.composed", "motherduck_main"),
    "partitioned-data": ("data_platform_pipelines.cli.composed", "partitioned_data_main"),
    "raw-data": ("data_platform_pipelines.cli.composed", "raw_data_main"),
    "raw-inventory": ("data_platform_pipelines.cli.composed", "raw_inventory_main"),
    "tidb": ("data_platform_pipelines.cli.composed", "tidb_main"),
}


def _epilog() -> str:
    names = ", ".join(sorted(_COMMANDS)) or "none yet"
    return f"Commands: {names}."


def _build_parser() -> argparse.ArgumentParser:
    """Build the top-level parser without duplicating child command options."""
    parser = argparse.ArgumentParser(
        prog="data-platform-pipelines",
        description="Run one data-platform pipeline command.",
        epilog=_epilog(),
        # The command list is printed as one line: wrapping would split names at their hyphens.
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "command",
        nargs="?",
        help="Command to run. Remaining arguments are passed to that command.",
    )
    parser.add_argument("arguments", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None) -> None:
    """Dispatch to a pipeline command while preserving its arguments."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return
    if args.command not in _COMMANDS:
        parser.error(f"unknown command {args.command!r}. {_epilog()}")
    module, function = _COMMANDS[args.command]
    handler: CommandHandler = getattr(import_module(module), function)
    handler(args.arguments)


if __name__ == "__main__":
    main()
