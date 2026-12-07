"""Loss-aware Silver decoders for the pinned World Bank and Eurostat snapshots."""

from __future__ import annotations

import itertools
import json
import math
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

WDI = "world-bank-wdi-gdp-resilience-2026-11-26"
CWON = "world-bank-cwon-2024-gdp-resilience-2026-11-26"
A10 = "eurostat-services-energy-time"
A64 = "eurostat-services-relative-prices"
EUROSTAT = {
    A10: ("nama_10_a10", "nama_10_a10_e"),
    A64: ("nama_10_a64", "nama_10_a64_e"),
}
WDI_UNITS = {
    "NY.GDP.MKTP.CD": "current_usd",
    "NY.GDP.MKTP.PP.CD": "current_international_dollar_ppp",
    "NY.GDP.MKTP.KD": "constant_2015_usd",
    "SP.POP.TOTL": "persons",
    "NV.AGR.TOTL.ZS": "percent_gdp",
    "NV.IND.TOTL.ZS": "percent_gdp",
    "NV.IND.MANF.ZS": "percent_gdp",
    "NV.SRV.TOTL.ZS": "percent_gdp",
}
CWON_UNITS = dict.fromkeys(
    (
        "NW.HCA.PC",
        "NW.NCA.SSOI.PC",
        "NW.NCA.TOTL.PC",
        "NW.NFA.PC",
        "NW.NFL.PC",
        "NW.PCA.PC",
        "NW.TOW.PC",
    ),
    "real_chained_2019_usd_per_capita",
)
COUNTRIES = tuple(
    sorted(
        [
            "AUT",
            "BEL",
            "BGR",
            "CHE",
            "CHN",
            "CYP",
            "CZE",
            "DEU",
            "DNK",
            "ESP",
            "EST",
            "FIN",
            "FRA",
            "GBR",
            "GRC",
            "HRV",
            "HUN",
            "IND",
            "IRL",
            "ITA",
            "JPN",
            "LTU",
            "LUX",
            "LVA",
            "MLT",
            "NLD",
            "POL",
            "PRT",
            "ROU",
            "SVK",
            "SVN",
            "SWE",
            "USA",
        ]
    )
)
DIMENSIONS = ("freq", "unit", "na_item", "nace_r2", "geo", "time")
MAX_CELLS = 1_000_000
Scalar = str | int | float | None
Row = tuple[Scalar, ...]


class SilverError(ValueError):
    """Malformed source, lineage, or Silver model contract."""


@dataclass(frozen=True, slots=True)
class RawFile:
    """Verified immutable source file and its original bytes."""

    path: str
    sha256: str
    payload: bytes


def _text(value: object, field: str, *, blank: bool = False) -> str:
    if not isinstance(value, str) or (not blank and not value.strip()):
        raise SilverError(f"Invalid text: {field}")
    return value


def _integer(value: object, field: str) -> int:
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        return int(value)
    raise SilverError(f"Invalid integer: {field}")


def _number(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise SilverError("Observation must be finite numeric or null.")
    return float(value)


def world_bank_rows(dataset: str, commit: str, files: dict[str, RawFile]) -> Iterator[Row]:
    """Expand the reviewed requested grid, preserving explicit nulls and absent rows."""
    if dataset == WDI:
        source_id, start, end, units = "2", 1995, 2025, WDI_UNITS
    elif dataset == CWON:
        source_id, start, end, units = "59", 1995, 2020, CWON_UNITS
    else:
        raise SilverError("Unsupported World Bank snapshot.")
    manifest_file = files["raw/acquisition-manifest.json"]
    manifest = json.loads(manifest_file.payload)
    if (
        str(manifest["source_id"]) != source_id
        or (manifest["start"], manifest["end"]) != (start, end)
        or tuple(sorted(manifest["countries"])) != COUNTRIES
        or set(manifest["coverage"]) != set(units)
    ):
        raise SilverError("World Bank acquisition manifest scope differs from the model.")

    for indicator, unit in sorted(units.items()):
        metadata = json.loads(files[f"raw/{indicator}.metadata.json"].payload)[1]
        if (
            len(metadata) != 1
            or metadata[0]["id"] != indicator
            or str(metadata[0]["source"]["id"]) != source_id
        ):
            raise SilverError(f"Unexpected World Bank metadata: {indicator}")
        name = _text(metadata[0]["name"], "indicator name")
        pattern = re.compile(r"raw/" + re.escape(indicator) + r"\.page-(\d+)\.json")
        pages = {
            int(match.group(1)): file
            for path, file in files.items()
            if (match := pattern.fullmatch(path))
        }
        if not pages or sorted(pages) != list(range(1, len(pages) + 1)):
            raise SilverError(f"Missing World Bank pages: {indicator}")
        seen: dict[tuple[str, int], Row] = {}
        total: int | None = None
        observed = 0
        for page, file in sorted(pages.items()):
            header, records = json.loads(file.payload)
            reported = _integer(header["total"], "total")
            if (
                str(header["sourceid"]) != source_id
                or _integer(header["page"], "page") != page
                or _integer(header["pages"], "pages") != len(pages)
                or (total is not None and total != reported)
                or not isinstance(records, list)
            ):
                raise SilverError(f"Invalid World Bank page: {indicator}/{page}")
            total = reported
            for position, record in enumerate(records):
                country = _text(record["countryiso3code"], "ISO3")
                year = _integer(record["date"], "year")
                key = (country, year)
                if (
                    record["indicator"]["id"] != indicator
                    or country not in COUNTRIES
                    or not start <= year <= end
                    or key in seen
                ):
                    raise SilverError(f"Invalid or duplicate World Bank observation: {key}")
                value = _number(record["value"])
                observed += int(value is not None)
                seen[key] = (
                    dataset,
                    commit,
                    source_id,
                    indicator,
                    name,
                    country,
                    year,
                    unit,
                    _text(record["unit"], "source unit", blank=True),
                    _text(record["obs_status"], "observation status", blank=True),
                    _integer(record["decimal"], "decimal"),
                    "observed" if value is not None else "explicit_null",
                    value,
                    file.path,
                    file.sha256,
                    position,
                )
        missing = len(COUNTRIES) * (end - start + 1) - len(seen)
        actual = (len(seen), observed, len(seen) - observed, missing)
        stats = manifest["coverage"][indicator]
        expected = tuple(
            stats[k] for k in ("records", "observed", "explicit_nulls", "absent_cells")
        )
        if actual != expected or len(seen) != total:
            raise SilverError(f"World Bank coverage differs from the manifest: {indicator}")
        for country, year in itertools.product(COUNTRIES, range(start, end + 1)):
            yield seen.get(
                (country, year),
                (
                    dataset,
                    commit,
                    source_id,
                    indicator,
                    name,
                    country,
                    year,
                    unit,
                    None,
                    None,
                    None,
                    "absent",
                    None,
                    manifest_file.path,
                    manifest_file.sha256,
                    None,
                ),
            )


def _ordered_codes(category: dict[str, Any], size: int) -> tuple[str, ...]:
    """Decode JSON-stat category indices in their declared order."""
    index = category["index"]
    if isinstance(index, list):
        ordered = tuple(_text(code, "category code") for code in index)
    elif isinstance(index, dict):
        positions: dict[int, str] = {}
        for code, position in index.items():
            if type(position) is not int or not 0 <= position < size or position in positions:
                raise SilverError("Invalid JSON-stat category position.")
            positions[position] = _text(code, "category code")
        if set(positions) != set(range(size)):
            raise SilverError("Incomplete JSON-stat category positions.")
        ordered = tuple(positions[i] for i in range(size))
    else:
        raise SilverError("Unsupported JSON-stat category index.")
    if len(ordered) != size or len(set(ordered)) != size:
        raise SilverError("JSON-stat category size or uniqueness mismatch.")
    return ordered


def _sparse(value: object, size: int) -> dict[int, Any]:
    """Retain membership as well as payload; a null is not an absent position."""
    if isinstance(value, list):
        if len(value) != size:
            raise SilverError("JSON-stat dense array size differs from dimensions.")
        return dict(enumerate(value))
    if not isinstance(value, dict):
        raise SilverError("Expected a JSON-stat sparse object or dense array.")
    result: dict[int, Any] = {}
    for key, cell in value.items():
        if not isinstance(key, str) or not re.fullmatch(r"0|[1-9][0-9]*", key):
            raise SilverError("Invalid JSON-stat cell position.")
        position = int(key)
        if position >= size or position in result:
            raise SilverError("Duplicate or out-of-range JSON-stat cell.")
        result[position] = cell
    return result


def eurostat_rows(dataset: str, commit: str, table: str, file: RawFile) -> Iterator[Row]:
    """Materialize the full declared national-accounts cube without aggregation."""
    if dataset not in EUROSTAT or table not in EUROSTAT[dataset]:
        raise SilverError("Unsupported Eurostat table.")
    obj = json.loads(file.payload)
    dims, sizes = obj["id"], obj["size"]
    if (
        not isinstance(dims, list)
        or len(dims) != len(DIMENSIONS)
        or set(dims) != set(DIMENSIONS)
        or not isinstance(sizes, list)
        or len(sizes) != len(dims)
        or any(type(size) is not int or size <= 0 for size in sizes)
    ):
        raise SilverError("Unexpected JSON-stat dimensions.")
    size = math.prod(sizes)
    if size > MAX_CELLS:
        raise SilverError("JSON-stat cube exceeds the model's cell limit.")
    categories = [
        _ordered_codes(obj["dimension"][dim]["category"], length)
        for dim, length in zip(dims, sizes, strict=True)
    ]
    values = _sparse(obj["value"], size)
    statuses = _sparse(obj.get("status", {}), size)
    for position, coordinates in enumerate(itertools.product(*categories)):
        coordinate = dict(zip(dims, coordinates, strict=True))
        year = _integer(coordinate["time"], "time")
        if coordinate["freq"] != "A" or not 1995 <= year <= 2025:
            raise SilverError("Unexpected national-accounts frequency or year.")
        value = _number(values.get(position))
        flag = statuses.get(position)
        if flag is not None:
            flag = _text(flag, "status", blank=True)
        presence = (
            "observed" if value is not None else "explicit_null" if position in values else "absent"
        )
        yield (
            dataset,
            commit,
            table,
            coordinate["freq"],
            coordinate["unit"],
            coordinate["na_item"],
            coordinate["nace_r2"],
            coordinate["geo"],
            year,
            presence,
            value,
            flag,
            file.path,
            file.sha256,
            position,
        )
