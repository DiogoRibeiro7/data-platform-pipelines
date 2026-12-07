"""Production guardrails and local-artifact previews; never connect to a real Neon target."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from test_ons_pay_curation import _ingested_fixture

from data_platform_pipelines.gdp_resilience.deploy import DatabaseTarget, DeploymentError
from data_platform_pipelines.ons_pay.curation import curate_ons_pay
from data_platform_pipelines.promotion.neon import GDP_TARGET, main

HOST = "ep-reviewed-production.example.eu-central-1.aws.neon.tech"
TARGET = DatabaseTarget(GDP_TARGET, HOST, "example_db", production=True)
DSN = f"host={HOST} port=5432 dbname=example_db user=reader sslmode=verify-full"
ARGS = ["--db-host", HOST, "--db-name", "example_db"]


def test_production_is_explicit_and_never_uses_development_credentials() -> None:
    with pytest.raises(DeploymentError):
        DatabaseTarget(GDP_TARGET, HOST, "example_db").validate()
    with pytest.raises(DeploymentError):
        DatabaseTarget("neon-dev-gdp", HOST, "example_db", production=True).validate()
    with pytest.raises(DeploymentError):
        TARGET.dsn({"DPL_GDP_POSTGRES_READER_DSN": DSN}, "READER")
    with pytest.raises(DeploymentError):
        TARGET.dsn({"DATABASE_URL": DSN}, "READER")
    assert TARGET.dsn({"DPL_PRODUCTION_READER_DSN": DSN}, "READER") == DSN


@pytest.mark.parametrize(
    "dsn",
    [
        DSN.replace(HOST, "ep-other.neon.tech"),
        DSN.replace("example_db", "other"),
        DSN.replace("verify-full", "require"),
        DSN + " hostaddr=127.0.0.1",
    ],
)
def test_production_rejects_mismatched_target(dsn: str) -> None:
    with pytest.raises(DeploymentError):
        TARGET.dsn({"DPL_PRODUCTION_READER_DSN": dsn}, "READER")


@pytest.mark.parametrize("operation", ["init-schema", "publish-gdp", "publish-ons"])
def test_writes_require_exact_host_confirmation(operation: str) -> None:
    with patch("psycopg.connect") as connect:
        for confirmation in ([], ["--confirm-host", "wrong.example"]):
            with pytest.raises(SystemExit) as exc:
                main([operation, *ARGS, *confirmation], environ={})
            assert exc.value.code == 2
        connect.assert_not_called()


def test_plan_is_inert(capsys: pytest.CaptureFixture[str]) -> None:
    with (
        patch("psycopg.connect") as connect,
        patch.object(DatabaseTarget, "dsn") as dsn,
    ):
        main(["plan", *ARGS], environ={})
        connect.assert_not_called()
        dsn.assert_not_called()
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "previewed"
    assert report["writes"] is False
    assert report["database_connected"] is False
    assert sum(report["gdp_tables"].values()) == 34_865


def test_ons_preview_reads_existing_curated_artifacts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("duckdb")
    store, receipt = _ingested_fixture(tmp_path)
    root = tmp_path / "curated"
    curated = curate_ons_pay(input_receipt=receipt, store=store, output_root=root)
    pins = json.loads(curated.receipt_path.read_text())["input"]
    with (
        patch("psycopg.connect") as connect,
        patch("urllib.request.urlopen") as upstream,
        patch.object(DatabaseTarget, "dsn") as dsn,
    ):
        main(
            [
                "preview-ons",
                *ARGS,
                "--data-root",
                str(root),
                "--registry-commit",
                pins["registry_commit"],
                "--source-sha256",
                pins["source_sha256"],
            ],
            environ={},
        )
        connect.assert_not_called()
        upstream.assert_not_called()
        dsn.assert_not_called()
    report = json.loads(capsys.readouterr().out)
    assert report["writes"] is False
    assert report["tables"]["geography_year"]["rows"] == 5
    assert report["tables"]["local_authority_yoy"]["rows"] == 6


def test_unified_cli_and_production_plan_do_not_import_optional_clients() -> None:
    """Protect base-install commands and the inert production plan from eager imports."""
    script = f"""
import importlib.abc
import sys

class BlockClients(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {{"duckdb", "psycopg", "pymongo", "fastapi"}}:
            raise AssertionError("Unexpected client import: " + fullname)

sys.meta_path.insert(0, BlockClients())
from data_platform_pipelines.cli.main import main
main({["neon-production", "plan", *ARGS]!r})
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["database_connected"] is False
