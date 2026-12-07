"""Independent, standard-library Python client for the loopback GDP research API."""

from __future__ import annotations

import argparse
import json
import math
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

PREFIX = "/v1/gdp-resilience"
COUNTS = {
    "country_economy_year": 1023,
    "country_wealth_year": 858,
    "eurostat_sector_year": 31248,
    "eurostat_concentration_year": 1736,
}
KEYS = {
    "country_economy_year": ("country_iso3", "year"),
    "country_wealth_year": ("country_iso3", "year"),
    "eurostat_sector_year": ("level", "geo", "sector", "year"),
    "eurostat_concentration_year": ("level", "geo", "year"),
}
MAX_BYTES = 2 * 1024 * 1024
Scalar = str | int | float | bool | None


class _NoRedirect(HTTPRedirectHandler):
    """Keep the request on the explicit local endpoint."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def _get(base_url: str, route: str, params: dict[str, str | int]) -> dict[str, Any]:
    """Bound each HTTP response and avoid ambient proxy settings."""
    address = urlsplit(base_url)
    if (
        address.scheme != "http"
        or address.hostname != "127.0.0.1"
        or address.username is not None
        or address.password is not None
        or address.path not in ("", "/")
        or address.query
        or address.fragment
        or address.port is None
        or not 1 <= address.port <= 65535
    ):
        raise ValueError("Use the numeric IPv4 loopback API URL and port.")
    url = base_url.rstrip("/") + PREFIX + route
    if params:
        url += "?" + urlencode(params)
    request = Request(url, headers={"Accept": "application/json", "Accept-Encoding": "identity"})
    with build_opener(ProxyHandler({}), _NoRedirect()).open(request, timeout=90) as response:
        payload = response.read(MAX_BYTES + 1)
    if len(payload) > MAX_BYTES:
        raise ValueError("GDP reader response exceeds its byte budget.")
    document = json.loads(payload)
    if not isinstance(document, dict):
        raise ValueError("Expected a JSON response object.")
    return document


def _text(value: object, pattern: str) -> str:
    if not isinstance(value, str) or re.fullmatch(pattern, value) is None:
        raise ValueError("Invalid response identity.")
    return value


def _integer(value: object) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Invalid response count.")
    return value


@dataclass(frozen=True, slots=True)
class AcceptedVintage:
    """An explicitly selected publication, including all table fingerprints."""

    vintage_sha256: str
    target_id: str
    identity: dict[str, Any]

    @classmethod
    def parse(cls, value: dict[str, Any]) -> AcceptedVintage:
        """Require complete acceptance metadata before consuming data."""
        if value.get("model_version") != 1:
            raise ValueError("Unexpected GDP model version.")
        tables = value["tables"]
        if not isinstance(tables, dict) or set(tables) != set(COUNTS):
            raise ValueError("Incomplete GDP publication.")
        for name, count in COUNTS.items():
            entry = tables[name]
            if _integer(entry["rows"]) != count:
                raise ValueError("Unexpected table coverage.")
            for key in ("parquet_sha256", "content_sha256"):
                _text(entry[key], r"[0-9a-f]{64}")
        for key in ("schema_sha256", "gold_receipt_sha256"):
            _text(value[key], r"[0-9a-f]{64}")
        return cls(
            _text(value["vintage_sha256"], r"[0-9a-f]{64}"),
            _text(value["target_id"], r"(?:local|neon-dev)-[a-z0-9][a-z0-9-]{0,62}"),
            value,
        )


@dataclass(frozen=True, slots=True)
class ResearchPage:
    """A bounded page with its verified source and publication identity."""

    vintage: AcceptedVintage
    table: str
    total: int
    limit: int
    offset: int
    rows: tuple[dict[str, Scalar], ...]


def discover(base_url: str) -> tuple[AcceptedVintage, ...]:
    """Discover the configured accepted identity; never choose one implicitly."""
    return tuple(
        AcceptedVintage.parse(value) for value in _get(base_url, "/vintages", {})["vintages"]
    )


def read_page(
    base_url: str,
    vintage: AcceptedVintage,
    table: str,
    *,
    country_iso3: str | None = None,
    geo: str | None = None,
    level: str | None = None,
    sector: str | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
    limit: int = 100,
    offset: int = 0,
) -> ResearchPage:
    """Read one explicit table page and verify its acceptance and natural keys."""
    if table not in COUNTS or type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Unknown table or page size.")
    if type(offset) is not int or not 0 <= offset <= 100_000:
        raise ValueError("Invalid offset.")
    filters: dict[str, str | int | None] = {
        "country_iso3": country_iso3,
        "geo": geo,
        "level": level,
        "sector": sector,
        "start_year": start_year,
        "end_year": end_year,
    }
    parameters: dict[str, str | int] = {
        "vintage_sha256": vintage.vintage_sha256,
        "limit": limit,
        "offset": offset,
    }
    parameters.update({k: v for k, v in filters.items() if v is not None})
    page = _get(base_url, "/tables/" + table, parameters)
    if (
        AcceptedVintage.parse(page["vintage"]) != vintage
        or page["table"] != table
        or _integer(page["limit"]) != limit
        or _integer(page["offset"]) != offset
    ):
        raise ValueError("Response does not match the selected publication/page.")
    total = _integer(page["total"])
    rows: list[dict[str, Scalar]] = []
    previous: tuple[Any, ...] | None = None
    for row in page["rows"]:
        if not isinstance(row, dict) or row.get("vintage_sha256") != vintage.vintage_sha256:
            raise ValueError("Response contains an unexpected row vintage.")
        for value in row.values():
            if value is not None and type(value) not in (str, int, float, bool):
                raise ValueError("Unexpected row value type.")
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError("Unexpected nonfinite row value.")
        year = _integer(row["year"])
        if (start_year is not None and year < start_year) or (
            end_year is not None and year > end_year
        ):
            raise ValueError("Response contains a year outside the selection.")
        for key in ("country_iso3", "geo", "level", "sector"):
            if filters[key] is not None and row.get(key) != filters[key]:
                raise ValueError("Response row differs from the selected filters.")
        natural_key = tuple(row[key] for key in KEYS[table])
        if any(value is None for value in natural_key) or (
            previous is not None and natural_key <= previous
        ):
            raise ValueError("Duplicate or unordered response key.")
        previous = natural_key
        rows.append(row)
    if total > COUNTS[table] or len(rows) != min(limit, max(0, total - offset)):
        raise ValueError("Incomplete or oversized response page.")
    return ResearchPage(vintage, table, total, limit, offset, tuple(rows))


def main() -> None:
    """Discover or query an exact accepted publication as JSON."""
    from dataclasses import asdict

    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--base-url", default="http://127.0.0.1:8001")
    parser.add_argument("--vintage-sha256")
    parser.add_argument("--target-id")
    parser.add_argument("--table", choices=tuple(COUNTS))
    parser.add_argument("--country-iso3")
    parser.add_argument("--geo")
    parser.add_argument("--level", choices=("a10", "a64"))
    parser.add_argument("--sector")
    parser.add_argument("--start-year", type=int)
    parser.add_argument("--end-year", type=int)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--offset", type=int, default=0)
    args = parser.parse_args()
    try:
        vintages = discover(args.base_url)
        if args.table is None and args.vintage_sha256 is None and args.target_id is None:
            print(json.dumps([asdict(vintage) for vintage in vintages], indent=2))
            return
        selected = [
            vintage
            for vintage in vintages
            if (vintage.vintage_sha256, vintage.target_id) == (args.vintage_sha256, args.target_id)
        ]
        if len(selected) != 1 or args.table is None:
            raise ValueError("Select the exact target, vintage and table.")
        result = read_page(
            args.base_url,
            selected[0],
            args.table,
            country_iso3=args.country_iso3,
            geo=args.geo,
            level=args.level,
            sector=args.sector,
            start_year=args.start_year,
            end_year=args.end_year,
            limit=args.limit,
            offset=args.offset,
        )
        print(json.dumps(asdict(result), indent=2, allow_nan=False))
    except (OSError, ValueError, TypeError, LookupError):
        parser.exit(1, "GDP reader failed: check the API and explicit accepted vintage.\n")


if __name__ == "__main__":
    main()
