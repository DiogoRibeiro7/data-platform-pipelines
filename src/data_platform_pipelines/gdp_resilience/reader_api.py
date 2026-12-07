"""Loopback research API for the accepted GDP Gold vintage."""

from typing import TYPE_CHECKING, Annotated, Literal

from data_platform_pipelines.gdp_resilience.reader import (
    GDPReader,
    PageQuery,
    ReaderError,
    SelectionError,
    VintageNotFound,
)

if TYPE_CHECKING:
    from fastapi import FastAPI

TableName = Literal[
    "country_economy_year",
    "country_wealth_year",
    "eurostat_sector_year",
    "eurostat_concentration_year",
]


def create_app(reader: GDPReader) -> "FastAPI":
    """Bind the API to a prevalidated local baseline, not a mutable latest pointer."""
    # The lab imports FastAPI (the serving extra) at module level; here it is imported when the
    # app is built, so that this module imports without the extra. The query types are the lab's,
    # as local names: annotations are not postponed, so FastAPI evaluates them in this scope.
    from fastapi import FastAPI, HTTPException, Query

    Vintage = Annotated[str, Query(pattern=r"^[0-9a-f]{64}$")]
    Year = Annotated[int | None, Query(ge=1995, le=2025)]
    Limit = Annotated[int, Query(ge=1, le=100)]
    Offset = Annotated[int, Query(ge=0, le=100_000)]
    app = FastAPI(title="GDP resilience research reader", version="1.0.0")

    @app.get("/health")
    def health() -> dict[str, str]:
        # Process liveness only; discovery/page requests prove data availability.
        return {"status": "ok"}

    @app.get("/v1/gdp-resilience/vintages")
    def vintages() -> dict[str, object]:
        try:
            return {"vintages": reader.discover()}
        except VintageNotFound:
            return {"vintages": []}
        except ReaderError:
            raise HTTPException(503, "Accepted GDP data is unavailable or invalid.") from None

    @app.get("/v1/gdp-resilience/tables/{table}")
    def page(
        table: TableName,
        vintage_sha256: Vintage,
        country_iso3: str | None = None,
        geo: str | None = None,
        level: str | None = None,
        sector: str | None = None,
        start_year: Year = None,
        end_year: Year = None,
        limit: Limit = 100,
        offset: Offset = 0,
    ) -> dict[str, object]:
        query = PageQuery(
            table=table,
            vintage_sha256=vintage_sha256,
            country_iso3=country_iso3,
            geo=geo,
            level=level,
            sector=sector,
            start_year=start_year,
            end_year=end_year,
            limit=limit,
            offset=offset,
        )
        try:
            return reader.read(query)
        except SelectionError as exc:
            raise HTTPException(422, str(exc)) from None
        except VintageNotFound:
            raise HTTPException(404, "Requested GDP vintage is unavailable.") from None
        except ReaderError:
            raise HTTPException(503, "Accepted GDP data is unavailable or invalid.") from None

    return app
