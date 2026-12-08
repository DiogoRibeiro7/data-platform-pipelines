"""The commands of data-platform-connectors and data-platform-lakehouse, under the lab's names.

The lab's ``data-platform-lab`` command runs these as they are. ``config`` and the provider
commands ``gcp``, ``bigquery``, ``firestore``, ``mongodb``, ``motherduck`` and ``tidb`` are
connectors' (:mod:`data_platform_connectors.cli`); ``generic-curate``, ``raw-data``,
``raw-inventory`` and ``partitioned-data`` are the lakehouse's. Each function here imports its
command when it runs, so running one command never loads another's modules, and every argument
reaches the command unchanged.

The provider commands sit below the lakehouse, yet two of their operations need it: they resolve
exact catalogue and Parquet pins through the research archive's pinned-source resolver
(:func:`data_platform_lakehouse.archive.source.resolve_pinned_source`), and ``motherduck query
--parquet-out`` writes through its verified Parquet export
(:func:`data_platform_lakehouse.parquet.export.export_parquet`). The lab's entry point installs
both into connectors when it is imported (``data_platform_lab/cli/main.py``). Here a provider
command installs them when it runs (:func:`install_lakehouse_services`), and ``config`` and the
lakehouse commands never do, so importing the dispatcher changes nothing in connectors.

Nothing here registers a provider, sets a deployment's default or reads an environment file.
The provider commands read the providers that a composition root has installed in connectors'
registry (:func:`data_platform_connectors.providers.registry.install_providers`) before it runs a
command, and their settings from the environment, exactly as connectors' own commands do. The
one difference from the lakehouse's own commands is ``raw-data --contract`` with no contract
resolver registered: it exits 1 with one line that says so (:func:`raw_data_main`).
"""

from __future__ import annotations

import sys
from collections.abc import Mapping

NO_CONTRACT_RESOLVER = "No raw contract resolver is registered."
"""The lakehouse's :class:`RegistryError` message when ``raw-data --contract`` finds none."""
NO_CONTRACT_RESOLVER_LINE = (
    "No raw contract resolver is registered; a composition root, such as the lab, must register "
    "one.\n"
)
"""What ``raw-data --contract`` prints to standard error then, before it exits with status 1."""


def install_lakehouse_services() -> None:
    """Install the lakehouse's source resolver and Parquet exporter where none is installed.

    Connectors' ``install_source_resolver`` and ``install_parquet_exporter`` return the service
    that they replace. A service the caller installed first is put back at once, so it is the
    one the command uses; installing a second time changes nothing.
    """
    from data_platform_connectors.cli.motherduck import install_parquet_exporter
    from data_platform_connectors.cli.support import install_source_resolver
    from data_platform_lakehouse.archive.source import resolve_pinned_source
    from data_platform_lakehouse.parquet.export import export_parquet

    resolver = install_source_resolver(resolve_pinned_source)
    if resolver is not None:
        install_source_resolver(resolver)
    exporter = install_parquet_exporter(export_parquet)
    if exporter is not None:
        install_parquet_exporter(exporter)


def config_main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """``config``: connectors' value-free configuration inspection."""
    from data_platform_connectors.cli.config import main

    main(argv, environ=environ)


def gcp_main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """``gcp``: connectors' Google Cloud checks, health, probes and quota."""
    install_lakehouse_services()
    from data_platform_connectors.cli.google import gcp_main as main

    main(argv, environ=environ)


def bigquery_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``bigquery``: connectors' BigQuery inspection, queries and pinned publications."""
    install_lakehouse_services()
    from data_platform_connectors.cli.google import bigquery_main as main

    main(argv, environ=environ)


def firestore_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``firestore``: connectors' Firestore inspection, queries and pinned publications."""
    install_lakehouse_services()
    from data_platform_connectors.cli.google import firestore_main as main

    main(argv, environ=environ)


def mongodb_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``mongodb``: connectors' MongoDB and Atlas checks, probes, publication and quota."""
    install_lakehouse_services()
    from data_platform_connectors.cli.mongodb import main

    main(argv, environ=environ)


def motherduck_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``motherduck``: connectors' MotherDuck checks, publication, reconciliation and queries."""
    install_lakehouse_services()
    from data_platform_connectors.cli.motherduck import main

    main(argv, environ=environ)


def tidb_main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """``tidb``: connectors' TiDB checks, probes, publication and quota."""
    install_lakehouse_services()
    from data_platform_connectors.cli.tidb import main

    main(argv, environ=environ)


def generic_curate_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``generic-curate``: the lakehouse's declarative Silver curation of pinned raw files."""
    from data_platform_lakehouse.curation.cli import main

    main(argv, environ=environ)


def raw_data_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``raw-data``: the lakehouse's resolution of trusted raw registry pins.

    ``--contract`` resolves a batch through the contract resolver that a higher layer registers
    in :data:`data_platform_lakehouse.raw.extensions.CONTRACT_RESOLVERS`. The lab's package root
    registers its source contracts' resolver; those contracts stay in the lab, so none is
    registered here unless a composition root registers one. Without one, the lakehouse's
    command raises a :class:`RegistryError`; here ``--contract`` prints one line that says so
    instead and exits with status 1, the lab's status when resolution fails. Every other error,
    another :class:`RegistryError` included, propagates unchanged.
    """
    from data_platform_core.config.extensions import RegistryError
    from data_platform_lakehouse.raw.cli import main

    try:
        main(argv, environ=environ)
    except RegistryError as error:
        if str(error) != NO_CONTRACT_RESOLVER:
            raise
        sys.stderr.write(NO_CONTRACT_RESOLVER_LINE)
        raise SystemExit(1) from None


def raw_inventory_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``raw-inventory``: the lakehouse's read-only audit of the raw registry mirror."""
    from data_platform_lakehouse.raw.inventory_cli import main

    main(argv, environ=environ)


def partitioned_data_main(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> None:
    """``partitioned-data``: the lakehouse's partitioned Parquet archive."""
    from data_platform_lakehouse.archive.partitioned_cli import main

    main(argv, environ=environ)
