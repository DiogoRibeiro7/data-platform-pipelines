"""Tests of the widget report."""

from unittest import mock

import pytest
from check_helpers import make_store

from example_lab.cli.main import main
from example_lab.widgets import report, report_cli
from example_lab.widgets.report import build

TARGET = "example_lab.widgets.report.import_module"


def test_build(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("example_lab.widgets.report.QUERY", "report.sql")
    monkeypatch.setattr(TARGET, lambda name: name)
    with mock.patch("example_lab.storage.s3.S3BlobStore.from_boto3"):
        assert build(make_store())
    assert report.__name__ == "example_lab.widgets.report"
    assert report_cli.main is not None
    main(["report"])


@mock.patch("example_lab.widgets.helpers.render")
def test_render(render: mock.Mock) -> None:
    assert report.LABEL == "example_lab"
