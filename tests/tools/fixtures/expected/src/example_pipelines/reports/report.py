"""Widget reports.

Rendering is described in :mod:`example_lab.widgets.helpers`.
"""

from __future__ import annotations

from importlib import import_module, resources
from typing import TYPE_CHECKING

from data_platform_core.arguments import ArgumentError, SafeParser
from data_platform_core.observability import RunMetadata, textfile
from data_platform_connectors.object_storage.local import BlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore
from example_pipelines.reports import helpers
from example_pipelines.reports.helpers import (
    render,
    summarise as summary,
)

if TYPE_CHECKING:
    from data_platform_connectors.object_storage.local import LocalBlobStore

QUERY = "report.sql"
LABEL = "example_lab"


def _sql(name: str) -> str:
    return resources.files("example_pipelines.reports").joinpath("sql", name).read_text("utf-8")


def build(store: BlobStore, local: LocalBlobStore | None = None) -> str:
    """Build one report from the packaged query."""
    import data_platform_connectors.object_storage.s3 as s3_module

    module = import_module("example_pipelines.reports.helpers")
    parser = SafeParser(prog="example-lab report")
    return render(
        _sql(QUERY),
        helpers,
        summary(store),
        module,
        s3_module,
        parser,
        ArgumentError,
        RunMetadata,
        textfile,
        S3BlobStore,
        local,
        LABEL,
    )
