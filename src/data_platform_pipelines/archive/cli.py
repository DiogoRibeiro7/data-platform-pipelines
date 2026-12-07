"""``research-data``: the lakehouse's research-data command, with this package's operations.

In the lab, ``research-data`` is the research archive's command, and the lab's package root
registers the operations that need domain models: ``models``, ``archive-gdp`` and ``archive-ons``
(:mod:`~data_platform_pipelines.archive.adapters_cli`), and the article contracts' ``resolve``.
The command itself is data-platform-lakehouse's (:mod:`data_platform_lakehouse.archive.cli`).
This module runs it with this package's three operations registered, under the lab's name. The
article contracts are not part of the pipelines, so ``resolve`` is not offered here.
"""

from __future__ import annotations

from collections.abc import Mapping

from data_platform_lakehouse.archive.cli import main as archive_main

from data_platform_pipelines.archive import adapters_cli


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Run the research-data command with ``models``, ``archive-gdp`` and ``archive-ons``."""
    adapters_cli.register()
    archive_main(argv, environ=environ)
