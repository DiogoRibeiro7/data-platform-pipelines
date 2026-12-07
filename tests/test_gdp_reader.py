"""Bounded query and read-only GDP API contract tests."""

from __future__ import annotations

from dataclasses import replace
from unittest.mock import Mock

import pytest

from data_platform_pipelines.gdp_resilience.postgres import TABLES, Row
from data_platform_pipelines.gdp_resilience.reader import (
    GDPReader,
    PageQuery,
    ReaderError,
    SelectionError,
    VintageNotFound,
)

VINTAGE = "a" * 64
BASE = PageQuery("country_economy_year", VINTAGE)


@pytest.mark.parametrize(
    "changes",
    [
        {"table": "arbitrary_sql"},
        {"vintage_sha256": "latest"},
        {"country_iso3": "PRT' OR 1=1"},
        {"geo": "PT"},
        {"sector": "C"},
        {"level": "a64"},
        {"start_year": 1994},
        {"end_year": 2026},
        {"start_year": 2020, "end_year": 2019},
        {"limit": 101},
        {"limit": True},
        {"offset": -1},
        {"offset": 100001},
    ],
)
def test_invalid_selections_fail_before_database_access(changes: dict[str, object]) -> None:
    with pytest.raises(SelectionError):
        replace(BASE, **changes).validate()  # type: ignore[arg-type]


def test_natural_order_filter_pagination_and_nulls() -> None:
    spec = TABLES["country_economy_year"]
    rows: tuple[Row, ...] = tuple(
        tuple(
            {"country_iso3": country, "year": year, "vintage_sha256": VINTAGE}.get(name)  # type: ignore[misc]
            for name in spec.column_names
        )
        for country, year in (("PRT", 2020), ("PRT", 2021), ("USA", 2020))
    )
    query = replace(BASE, country_iso3="PRT", limit=1, offset=1)
    page = query.page(rows)
    assert page["total"] == 2
    assert page["rows"] == [dict(zip(spec.column_names, rows[1], strict=True))]
    assert replace(query, offset=9).page(rows)["rows"] == []
    assert replace(query, start_year=2021, offset=0).page(rows)["total"] == 1


def test_http_contract_requires_explicit_pins_and_redacts_errors() -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from data_platform_pipelines.gdp_resilience.reader_api import create_app

    reader = Mock(spec=GDPReader)
    client = TestClient(create_app(reader))
    prefix = "/v1/gdp-resilience"
    url = f"{prefix}/tables/country_economy_year"
    assert client.get("/health").json() == {"status": "ok"}
    assert client.get(url).status_code == 422
    assert (
        client.get(f"{prefix}/tables/invalid", params={"vintage_sha256": VINTAGE}).status_code
        == 422
    )
    assert client.post(f"{prefix}/vintages").status_code == 405
    reader.read.side_effect = SelectionError("Invalid filter.")
    assert client.get(url, params={"vintage_sha256": VINTAGE, "geo": "PT"}).status_code == 422
    reader.read.side_effect = VintageNotFound()
    assert client.get(url, params={"vintage_sha256": VINTAGE}).status_code == 404
    reader.read.side_effect = ReaderError("private connection secret")
    response = client.get(url, params={"vintage_sha256": VINTAGE})
    assert response.status_code == 503 and "private connection secret" not in response.text
    reader.discover.side_effect = VintageNotFound()
    assert client.get(f"{prefix}/vintages").json() == {"vintages": []}
