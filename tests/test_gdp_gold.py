"""Regression checks for Gold SQL semantics and trusted Silver selection."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from test_gdp_silver import _receipt_fixture

from data_platform_pipelines.gdp_resilience.gold import (
    SILVER_COUNTS,
    TABLE_DATASET,
    GoldError,
    _models,
    prepare_gold,
)
from data_platform_pipelines.gdp_resilience.gold_cli import main
from data_platform_pipelines.gdp_resilience.silver import prepare_silver


def test_gold_preview_binds_complete_silver_vintage(tmp_path: Path) -> None:
    config, handoffs, batch, receipts, _ = _receipt_fixture(tmp_path)
    prepared = prepare_silver(config, handoffs, batch, receipts)
    receipt: dict[str, Any] = {
        "pipeline_name": "gdp_resilience_silver",
        "status": "success",
        "schema_version": 1,
        "model_version": 1,
        "run_id": "a" * 32,
        "inputs": [
            {
                "dataset_id": item.plan.dataset_id,
                "registry_commit": item.plan.commit,
                "manifest_sha256": item.manifest_sha256,
                "bronze_receipt_sha256": item.receipt_sha256,
                "objects_verified": len(item.plan.objects),
            }
            for item in prepared
        ],
        "outputs": [
            {
                "table": table,
                "dataset_id": dataset,
                "path": "/previous/runner/untrusted-path.parquet",
                "rows": SILVER_COUNTS[table],
                "sha256": "b" * 64,
                "status": "reused",
            }
            for table, dataset in TABLE_DATASET.items()
        ],
    }
    receipt_path = tmp_path / "silver.json"
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    root = tmp_path / "silver"
    first = prepare_gold(config, handoffs, receipt_path, root)
    assert len(first.inputs) == 6
    assert all(item.path.is_relative_to(root) for item in first.inputs)
    receipt["run_id"] = "c" * 32
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    second = prepare_gold(config, handoffs, receipt_path, root)
    assert first.vintage_sha256 == second.vintage_sha256
    assert first.receipt_sha256 != second.receipt_sha256
    with patch(
        "data_platform_pipelines.gdp_resilience.gold_cli.materialize_gold",
        side_effect=AssertionError("Preview attempted materialization"),
    ):
        main(
            [
                "--sources",
                str(config),
                "--handoff-dir",
                str(handoffs),
                "--silver-receipt",
                str(receipt_path),
                "--silver-root",
                str(root),
                "--output-root",
                str(tmp_path / "output"),
            ]
        )
    assert not (tmp_path / "output").exists()
    receipt["outputs"].pop()
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    with pytest.raises(GoldError, match="Missing or duplicate"):
        prepare_gold(config, handoffs, receipt_path, root)


def test_country_growth_uses_consecutive_years_and_positive_denominator() -> None:
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect(":memory:") as con:
        con.execute(
            "CREATE TABLE wdi_observations(country_iso3 VARCHAR, year INTEGER, "
            "indicator VARCHAR, value DOUBLE, presence VARCHAR)"
        )
        for year, gdp, population in ((2000, 100, 10), (2001, 120, 10), (2003, 150, 0)):
            for code, value in (
                ("NY.GDP.MKTP.KD", gdp),
                ("SP.POP.TOTL", population),
                ("NV.AGR.TOTL.ZS", 10),
                ("NV.IND.TOTL.ZS", 30),
                ("NV.IND.MANF.ZS", 20),
                ("NV.SRV.TOTL.ZS", 50),
            ):
                con.execute(
                    "INSERT INTO wdi_observations VALUES ('PRT', ?, ?, ?, 'observed')",
                    [year, code, value],
                )
        sql = _models()["country_economy_year"]
        rows = con.execute(
            "SELECT year, real_gdp_per_capita_2015_usd, real_gdp_yoy_pct, "
            "hhi_three_broad_sectors, hhi_four_sectors "
            f"FROM ({sql}) ORDER BY year"
        ).fetchall()
        assert rows[0][1] == 10
        assert rows[0][2] is None
        assert rows[1][2] == pytest.approx(20)
        assert rows[2][1:3] == (None, None)
        assert rows[0][3] == pytest.approx((100 + 900 + 2500) / 8100)
        assert rows[0][4] == pytest.approx((100 + 100 + 400 + 2500) / 8100)


def test_eurostat_concentration_rejects_incomplete_partition() -> None:
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect(":memory:") as con:
        con.execute(
            "CREATE TABLE eurostat_sector_year(level VARCHAR, geo VARCHAR, year INTEGER, "
            "partition_member BOOLEAN, nominal_gva_million_eur DOUBLE, "
            "total_nominal_gva_million_eur DOUBLE)"
        )
        for year in (2000, 2001, 2002):
            for index in range(10):
                value = None if year == 2001 and index == 0 else 10
                total = 90 if year == 2002 else 100
                con.execute(
                    "INSERT INTO eurostat_sector_year VALUES ('a10','PT',?,true,?,?)",
                    [year, value, total],
                )
            # An overlay must not enter the concentration denominator.
            con.execute(
                "INSERT INTO eurostat_sector_year VALUES ('a10','PT',?,false,50,100)",
                [year],
            )
        sql = _models()["eurostat_concentration_year"]
        rows = con.execute(
            f"SELECT year, complete_partition, hhi FROM ({sql}) ORDER BY year"
        ).fetchall()
        assert rows[0][:2] == (2000, True)
        assert rows[0][2] == pytest.approx(0.1)
        assert rows[1:] == [(2001, False, None), (2002, False, None)]
