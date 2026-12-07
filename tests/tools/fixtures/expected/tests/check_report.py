"""Tests of the widget report."""

from unittest import mock

import pytest
from check_helpers import make_store

from example_pipelines.cli.main import main
from example_pipelines.reports import report, cli as report_cli
from example_pipelines.reports.report import build

TARGET = "example_pipelines.reports.report.import_module"


def test_build(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("example_pipelines.reports.report.QUERY", "report.sql")
    monkeypatch.setattr(TARGET, lambda name: name)
    with mock.patch("data_platform_connectors.object_storage.s3.S3BlobStore.from_boto3"):
        assert build(make_store())
    assert report.__name__ == "example_pipelines.reports.report"
    assert report_cli.main is not None
    main(["report"])


@mock.patch("example_pipelines.reports.helpers.render")
def test_render(render: mock.Mock) -> None:
    assert report.LABEL == "example_lab"
