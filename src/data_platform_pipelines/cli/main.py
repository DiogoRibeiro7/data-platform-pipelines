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
    # P6-4 ONS refresh and monitoring: ons-pay-curate, ons-pay-refresh, ons-pay-transform,
    #      ons-pay-monitor, ons-pay-job-status, ons-pay-load-verify
    # P6-5a ONS publication: ons-pay-publish, ons-pay-publish-plan, ons-pay-publication-history,
    #       ons-pay-publication-status
    # P6-5b ONS serving and releases: ons-pay-serve, ons-pay-compare
    # P6-6 ONS alerting: ons-pay-release
    # P6-7 Promotion: neon-production, ons-pay-postgres
    # P6-9 Research refresh: research-refresh
    # P6-10 Composed CLI: the provider commands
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
