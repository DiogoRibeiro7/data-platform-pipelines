"""Widget reports.

Rendering is described in :mod:`example_lab.widgets.helpers`.
"""

from __future__ import annotations

from importlib import import_module, resources
from typing import TYPE_CHECKING

from example_lab.arguments import ArgumentError, SafeParser
from example_lab.observability import RunMetadata, textfile
from example_lab.storage import BlobStore, S3BlobStore
from example_lab.widgets import helpers
from example_lab.widgets.helpers import (
    render,
    summarise as summary,
)

if TYPE_CHECKING:
    from example_lab.storage.local import LocalBlobStore

QUERY = "report.sql"
LABEL = "example_lab"


def _sql(name: str) -> str:
    return resources.files("example_lab.widgets").joinpath("sql", name).read_text("utf-8")


def build(store: BlobStore, local: LocalBlobStore | None = None) -> str:
    """Build one report from the packaged query."""
    import example_lab.storage.s3 as s3_module

    module = import_module("example_lab.widgets.helpers")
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
