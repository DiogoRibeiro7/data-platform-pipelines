"""Smoke tests of the PostgreSQL dataset service and its ``postgres-service`` command, offline.

The statements, reports and ledger digests are compared with the lab's in
``test_lab_compatibility_registry.py``; the live behaviour is tested against PostgreSQL by the
pull request that moves the dataset-service live test.
"""

from __future__ import annotations

import json
from importlib.resources import files
from types import SimpleNamespace
from typing import Any

import pytest

from data_platform_pipelines.cli.main import main as pipelines_main
from data_platform_pipelines.serving import postgres_service


def test_the_migrations_ship_with_the_package_and_hash_their_lf_bytes() -> None:
    (migration,) = postgres_service.migrations()
    packaged = files("data_platform_pipelines.serving").joinpath("sql", migration.name)
    sql = packaged.read_bytes().decode("utf-8").replace("\r\n", "\n")
    assert migration.sql == sql
    assert "\r" not in migration.sql
    assert migration.describe() == {
        "version": 1,
        "name": "0001_curated_dataset_service.sql",
        "sha256": migration.sha256,
    }


def test_the_command_previews_the_plan_without_settings(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DPL_POSTGRES_SERVICE_DSN", raising=False)
    pipelines_main(["postgres-service"])
    report = json.loads(capsys.readouterr().out)
    assert report == postgres_service.preview_service()
    assert report["writes"] is False
    assert [item["name"] for item in report["migrations"]] == ["0001_curated_dataset_service.sql"]


def test_verify_without_a_connection_setting_exits_2_before_connecting(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DPL_POSTGRES_SERVICE_DSN", raising=False)
    with pytest.raises(SystemExit) as stopped:
        pipelines_main(["postgres-service", "--verify"])
    assert stopped.value.code == 2
    assert "Set DPL_POSTGRES_SERVICE_DSN" in capsys.readouterr().err


@pytest.mark.parametrize(
    "connection",
    [
        SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=0)),
        SimpleNamespace(autocommit=False, info=SimpleNamespace(transaction_status=2)),
    ],
)
def test_an_injected_connection_must_be_idle_without_autocommit(connection: Any) -> None:
    for operation in (postgres_service.verify_service, postgres_service.apply_migrations):
        with pytest.raises(postgres_service.PostgresServiceError, match="idle connection"):
            operation(connection)
