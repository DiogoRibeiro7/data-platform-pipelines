"""Guardrails for the explicit GDP deployment orchestration."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from data_platform_pipelines.gdp_resilience.deploy import (
    DatabaseTarget,
    DeploymentError,
    Inputs,
    StorageTarget,
    _receipt_path,
)
from data_platform_pipelines.gdp_resilience.deploy_cli import main

R2 = "https://" + "a" * 32 + ".r2.cloudflarestorage.com"
HOST = "ep-reviewed-development.example.eu-central-1.aws.neon.tech"
TARGET = DatabaseTarget("neon-dev-gdp", HOST, "neondb")
DSN = f"host={HOST} port=5432 dbname=neondb user=gdp_reader sslmode=verify-full"


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://" + "a" * 32 + ".r2.cloudflarestorage.com",
        R2 + "/bucket",
        R2 + "@evil.example",
        "https://s3.amazonaws.com",
        "https://example.com",
    ],
)
def test_r2_requires_explicit_account_endpoint(tmp_path: Path, endpoint: str) -> None:
    with pytest.raises(DeploymentError):
        StorageTarget("r2", tmp_path, "example-bucket", endpoint).describe()


def test_storage_plan_is_inert_and_requires_explicit_r2_keys(tmp_path: Path) -> None:
    target = StorageTarget("r2", tmp_path / "unused", "example-bucket", R2)
    assert target.describe()["key_prefix"] == "research/raw"
    with patch("data_platform_pipelines.gdp_resilience.deploy.S3BlobStore.from_boto3") as create:
        with pytest.raises(DeploymentError):
            target.store({})
        with pytest.raises(DeploymentError):
            target.store(
                {
                    "AWS_ACCESS_KEY_ID": "id",
                    "AWS_SECRET_ACCESS_KEY": "key",
                    "AWS_SESSION_TOKEN": "unexpected",
                }
            )
        create.assert_not_called()
        target.store({"AWS_ACCESS_KEY_ID": "id", "AWS_SECRET_ACCESS_KEY": "key"})
        assert create.call_args.kwargs["region_name"] == "auto"
        assert create.call_args.kwargs["key_prefix"] == "research/raw"
    assert not (tmp_path / "unused").exists()


@pytest.mark.parametrize(
    "dsn",
    [
        DSN.replace(HOST, "ep-other.neon.tech"),
        DSN.replace("neondb", "other"),
        DSN.replace("5432", "6432"),
        DSN.replace("verify-full", "require"),
        DSN.replace("port=5432 ", ""),
        DSN + " hostaddr=127.0.0.1",
        DSN + " service=other",
        DSN + " options=-csearch_path=public",
    ],
)
def test_development_dsn_fails_closed(dsn: str) -> None:
    with pytest.raises(DeploymentError):
        TARGET.dsn({"DPL_GDP_POSTGRES_READER_DSN": dsn}, "READER")


def test_no_ambient_credentials_or_routing_fallback() -> None:
    assert TARGET.dsn({"DPL_GDP_POSTGRES_READER_DSN": DSN}, "READER") == DSN
    with pytest.raises(DeploymentError):
        TARGET.dsn({"DATABASE_URL": DSN}, "READER")
    with pytest.raises(DeploymentError):
        TARGET.dsn({"DPL_GDP_POSTGRES_READER_DSN": DSN, "PGHOSTADDR": "127.0.0.1"}, "READER")
    with pytest.raises(DeploymentError):
        DatabaseTarget("neon-dev-gdp", HOST.replace("ep-", "ep-pooler-"), "neondb").validate()
    with pytest.raises(DeploymentError):
        DatabaseTarget("production", HOST, "neondb").validate()
    with pytest.raises(DeploymentError):
        DatabaseTarget("local-gdp", HOST, "neondb").validate()


def test_prepared_receipt_path_cannot_escape_workspace(tmp_path: Path) -> None:
    inputs = Inputs(tmp_path / "sources", tmp_path / "handoffs", tmp_path)
    for name in ("../../foreign.json", "/tmp/foreign.json", "latest.json"):
        with pytest.raises(DeploymentError):
            _receipt_path(inputs, name, "gdp_resilience_gold_", "a" * 64)


def test_preview_never_constructs_storage_or_reads_credentials(tmp_path: Path) -> None:
    args = [
        "plan",
        "--sources",
        str(tmp_path / "sources"),
        "--handoff-dir",
        str(tmp_path / "handoffs"),
        "--work-root",
        str(tmp_path / "work"),
        "--backend",
        "local",
    ]
    with (
        patch(
            "data_platform_pipelines.gdp_resilience.deploy_cli.preview_sources",
            return_value={"writes": False},
        ),
        patch(
            "data_platform_pipelines.gdp_resilience.deploy_cli.prepare_deployment",
            side_effect=AssertionError("unexpected prepare"),
        ) as prepare,
    ):
        main(args, environ={})
        prepare.assert_not_called()
    assert not (tmp_path / "work").exists()
