"""Exercise the actual deployment CLI against a disposable, isolated local target."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from data_platform_pipelines.archive.cli import main as research_main
from data_platform_pipelines.gdp_resilience.deploy_cli import main

pytestmark = pytest.mark.skipif(
    os.environ.get("DPL_GDP_DEPLOY_TEST") != "1",
    reason="Requires explicit opt-in and disposable loopback PostgreSQL.",
)


def test_staged_deployment(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Prepare, publish, independently verify and replay the real four-table vintage."""
    from psycopg.conninfo import conninfo_to_dict

    settings = {
        f"DPL_GDP_POSTGRES_{role}_DSN": os.environ[f"DPL_GDP_DEPLOY_{role}_DSN"]
        for role in ("ADMIN", "WRITER", "READER")
    }
    for value in settings.values():
        dsn = conninfo_to_dict(value)
        assert dsn["host"] == "127.0.0.1" and dsn["dbname"] == "dpl_gdp_deploy_ci"
        assert dsn["port"] == "5432"

    sources = Path(__file__).resolve().parents[1] / "configs/gdp-resilience-sources.json"
    handoffs = Path(os.environ["DPL_GDP_DEPLOY_HANDOFFS"])
    root = tmp_path / "work"
    common = [
        "--sources",
        str(sources),
        "--handoff-dir",
        str(handoffs),
        "--work-root",
        str(root),
    ]
    storage = ["--backend", "local"]
    existing = os.environ.get("DPL_GDP_DEPLOY_OBJECT_ROOT")
    if existing:
        storage += ["--object-root", existing]
    target = [
        "--target-id",
        "local-ci-gdp-deployment",
        "--db-host",
        "127.0.0.1",
        "--db-name",
        "dpl_gdp_deploy_ci",
    ]

    def run(args: list[str], *, credentials: bool = False) -> dict[str, object]:
        main(args, environ=settings if credentials else {})
        result = json.loads(capsys.readouterr().out)
        assert isinstance(result, dict)
        return result

    preview = run(["plan", *common, *storage])
    assert preview["writes"] is False and preview["objects"] == 53
    assert not root.exists()
    prepared = run(["prepare", *common, *storage])
    assert prepared["status"] == "prepared"
    assert prepared["bronze_objects"] == 53 and prepared["bronze_bytes"] == 8_518_600
    receipt = Path(str(prepared["prepared_path"]))
    assert receipt.is_file()
    pins = [
        "--prepared-receipt",
        str(receipt),
        "--vintage-sha256",
        str(prepared["vintage_sha256"]),
    ]
    projected = run(["preview", *common, *pins])
    assert projected["tables"] == prepared["tables"]
    assert run(["init-schema", *target], credentials=True)["created"] is True

    # No ledger is created by a verify-only request.
    with pytest.raises(SystemExit) as missing:
        main(["verify", *common, *pins, *target], environ=settings)
    assert missing.value.code == 1
    capsys.readouterr()
    first = run(["publish", *common, *pins, *target], credentials=True)
    assert first["status"] == "verified" and first["tables"] == prepared["tables"]
    publication = json.loads(Path(str(first["publication_receipt"])).read_text())
    assert publication["created"] is True
    second = run(["publish", *common, *pins, *target], credentials=True)
    replay = json.loads(Path(str(second["publication_receipt"])).read_text())
    assert replay["created"] is False
    assert first["tables"] == second["tables"]
    checked = run(["verify", *common, *pins, *target], credentials=True)
    assert checked["status"] == "verified" and checked["publication_receipt"] is None
    assert checked["tables"] == first["tables"]
    # Archive all ten actual verified GDP tables without a database connection.
    archive = tmp_path / "research-archive"
    cache = tmp_path / "research-cache"
    archive_args = [
        "archive-gdp",
        *common,
        *pins,
        "--backend",
        "local",
        "--archive-root",
        str(archive),
    ]
    research_main(archive_args, environ={})
    archive_plan = json.loads(capsys.readouterr().out)
    assert archive_plan["writes"] is False and not archive.exists()
    research_main([*archive_args, "--apply"], environ={})
    archived = json.loads(capsys.readouterr().out)
    assert archived["catalog_sha256"] == archive_plan["catalog_sha256"]
    assert archived["files_published"] == 10
    assert sum(row["rows"] for row in archived["tables"] if row["layer"] == "gold") == 34865
    assert sum(row["rows"] for row in archived["tables"] if row["layer"] == "silver") == 331134
    research_main([*archive_args, "--apply"], environ={})
    archive_replay = json.loads(capsys.readouterr().out)
    assert archive_replay["catalog_sha256"] == archived["catalog_sha256"]
    assert archive_replay["files_reused"] == 10 and not archive_replay["catalogue_published"]
    reader_args = ["--backend", "local", "--archive-root", str(archive), "--cache-root", str(cache)]
    research_main(["search", "--query", "GDP per capita", *reader_args], environ={})
    discovered = json.loads(capsys.readouterr().out)["datasets"]
    (economy,) = [
        row for row in discovered if row["dataset_id"] == "gdp-resilience.country_economy_year"
    ]
    assert economy["rows"] == 1023 and "PRT" in economy["geographies"]
    assert economy["first_year"] == 1995 and economy["last_year"] == 2025
    pin = [
        "--dataset-id",
        economy["dataset_id"],
        "--catalog-sha256",
        economy["catalog_sha256"],
        "--parquet-sha256",
        economy["parquet_sha256"],
        *("--column", "country_iso3", "--column", "year"),
        *("--column", "real_gdp_per_capita_2015_usd"),
    ]
    research_main(["load", *pin, *reader_args], environ={})
    loaded = json.loads(capsys.readouterr().out)
    research_main(["load", *pin, "--cache-root", str(cache)], environ={})
    assert json.loads(capsys.readouterr().out) == loaded
    import duckdb

    with duckdb.connect(":memory:") as connection:
        count = connection.execute(
            "SELECT count(*) FROM read_parquet(?) WHERE country_iso3='PRT'",
            [loaded["path"]],
        ).fetchone()
        assert count == (31,)
    r_tested = False
    evidence = Path(os.environ["DPL_GDP_DEPLOY_TEST_EVIDENCE"])
    evidence.write_text(
        json.dumps(
            {
                "prepared": prepared,
                "published": publication,
                "replay": replay,
                "verified": checked,
                "test_target": "disposable_local",
                "research_catalog_sha256": archived["catalog_sha256"],
                "research_archived_tables": len(archived["tables"]),
                "research_offline_reuse": True,
                "research_r_resolver": r_tested,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
