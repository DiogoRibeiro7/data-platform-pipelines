"""Byte-equality with data-platform-lab for the P6-2 modules: the GDP resilience data path.

Bronze (``gdp_resilience/bronze.py``) checks four registry snapshots against independent pins,
loads them through the registry fetch and replays them from verified storage. Silver
(``gdp_resilience/silver.py``, with the decoders of ``gdp_resilience/decode.py``) binds every
Bronze receipt and writes typed Parquet tables whose SHA-256 its receipt records. Gold
(``gdp_resilience/gold.py``) derives the input vintage's identity from them, runs the packaged
SQL models and records the digests of the SQL and of every output. Archived catalogues and
serving tables carry these receipts, digests and identities, so they must not change when the
lab starts importing these modules from here. Every expected value below was computed by running
the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export, with DataExcept 1.2.0, DuckDB
2.0.1 and pyarrow 26.0.1, on Python 3.13; 3.11, 3.12 and 3.14 give the same values), and frozen
here. DuckDB writes the Parquet bytes: another release may write other bytes. The scenario code
is shared: it is the code that ran against the lab.

Clocks and run identifiers are fixed, and HTTPS is a recording stand-in. The four snapshots are
small synthetic examples with the real datasets' identities and the shapes the decoders accept:
the World Bank grids are complete (8,184 and 6,006 rows, as in the lab), and the Eurostat cubes
are small, so the scenarios give Gold their row counts. Each stage's receipts are rewritten with
neutral paths and LF line ends before the next stage reads them, so that identities which hash a
receipt do not depend on the machine. The lab's CI replay of the 53 real objects (8,518,600
bytes, every object reused) needs the public registry over HTTPS: here the committed inventory
of those objects is read offline, and a synthetic batch is replayed from verified storage.
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import hashlib
import io
import itertools
import json
import math
import os
import re
import shutil
import sys
import tempfile
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import asdict
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.gdp_resilience import (
    bronze,
    decode,
    gold,
    gold_cli,
    silver,
    silver_cli,
)
from data_platform_pipelines.registry import fetch as registry_fetch
from data_platform_pipelines.registry import handoff as registry_handoff

SOURCE_COMMIT = "3c77d3129c0fd0676b63c0ffa518bc9b7d261211"
SOURCES = Path(__file__).resolve().parents[1] / "configs" / "gdp-resilience-sources.json"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# ingestion/gdp_resilience_batch.py, curation/gdp_silver_decode.py, curation/gdp_silver.py,
# curation/gdp_silver_cli.py, curation/gdp_gold.py and curation/gdp_gold_cli.py, with the
# curation/sql/gdp_gold_*.sql models, at SOURCE_COMMIT. ``scenarios`` takes ``modules``, the
# modules it drives in the roles the lab's play (``bronze``, ``decode``, ``silver``,
# ``silver_cli``, ``gold`` and ``gold_cli``, the registry ``handoff`` and ``fetch`` modules they
# build on, the ``LocalBlobStore`` class, and ``sources``, the path of the committed
# configs/gdp-resilience-sources.json), and an empty scratch directory.

REPOSITORY = "DiogoRibeiro7/data"
"""The public registry that the Bronze batch accepts; every handoff and receipt names it."""
WDI = "world-bank-wdi-gdp-resilience-2026-11-26"
CWON = "world-bank-cwon-2024-gdp-resilience-2026-11-26"
A10 = "eurostat-services-energy-time"
A64 = "eurostat-services-relative-prices"
COMMITS = {WDI: "1" * 40, CWON: "1" * 40, A10: "2" * 40, A64: "3" * 40}
COUNTRIES = (
    "USA",
    "SWE",
    "SVN",
    "SVK",
    "ROU",
    "PRT",
    "POL",
    "NLD",
    "MLT",
    "LVA",
    "LUX",
    "LTU",
    "JPN",
    "ITA",
    "IRL",
    "IND",
    "HUN",
    "HRV",
    "GRC",
    "GBR",
    "FRA",
    "FIN",
    "EST",
    "ESP",
    "DNK",
    "DEU",
    "CZE",
    "CYP",
    "CHN",
    "CHE",
    "BGR",
    "BEL",
    "AUT",
)
"""The 33 economies of both World Bank grids, in reverse order: the decoder sorts them."""
WDI_INDICATORS = {
    "NY.GDP.MKTP.CD": ("GDP (current US$)", 2.5e11),
    "NY.GDP.MKTP.PP.CD": ("GDP, PPP (current international $)", 4.75e11),
    "NY.GDP.MKTP.KD": ("GDP (constant 2015 US$)", 2.25e11),
    "SP.POP.TOTL": ("Population, total", 1.04e7),
    "NV.AGR.TOTL.ZS": ("Agriculture, value added (% of GDP)", 2.0),
    "NV.IND.TOTL.ZS": ("Industry, value added (% of GDP)", 19.5),
    "NV.IND.MANF.ZS": ("Manufacturing, value added (% of GDP)", 11.25),
    "NV.SRV.TOTL.ZS": ("Services, value added (% of GDP)", 66.5),
}
CWON_INDICATORS = {
    "NW.TOW.PC": ("Total wealth per capita", 400000.0),
    "NW.PCA.PC": ("Produced capital per capita", 120000.0),
    "NW.HCA.PC": ("Human capital per capita", 250000.0),
    "NW.NCA.TOTL.PC": ("Renewable natural capital per capita", 15000.0),
    "NW.NCA.SSOI.PC": ("Nonrenewable natural capital per capita", 500.0),
    "NW.NFA.PC": ("Net foreign assets per capita", 30000.0),
    "NW.NFL.PC": ("Net foreign liabilities per capita", 25000.0),
}
WDI_CELLS = {"PRT": (2022, 2023, 2024), "USA": (2023, 2024), "DEU": (2024,)}
CWON_CELLS = {"BGR": (1995, 1996, 1997), "PRT": (2019, 2020)}
"""The cells each World Bank source reports; every other cell of the grid is absent."""
NULL_CELLS = {("DEU", 2024), ("PRT", 2019)}
"""Reported cells whose value is an explicit null."""
SCALE = {"PRT": 1.0, "USA": 12.5, "DEU": 3.0, "BGR": 0.25}
A10_SECTORS = ("TOTAL", "A", "B-E", "C", "F", "G-I", "J", "K", "L", "M_N", "O-Q", "R-U")
A10_SHARES = dict(zip(A10_SECTORS, (100, 2, 20, 14, 6, 18, 5, 4, 10, 9, 19, 7), strict=True))
A64_SECTORS = (
    "TOTAL",
    "A",
    "B",
    "C",
    "D",
    "E",
    "F",
    "G",
    "H",
    "I",
    "J",
    "J61",
    "K",
    "L",
    "M",
    "N",
    "O",
    "P",
    "Q",
    "Q86",
    "Q87_Q88",
    "R",
    "S",
    "T",
    "U",
)
A64_SHARES = dict(
    zip(
        A64_SECTORS,
        (100, 2, 1, 14, 2, 1, 6, 10, 5, 3, 5, 2, 4, 10, 6, 3, 6, 5, 7, 4, 2, 2, 3, 5, 0.5),
        strict=True,
    )
)
GEO_SCALE = {"EU27_2020": 50.0, "PT": 1.0, "NO": 3.0}
EUROSTAT_ROWS = {"nama_10_a10": 216, "nama_10_a10_e": 48, "nama_10_a64": 200, "nama_10_a64_e": 50}
"""Cells of the small Eurostat cubes: the rows Silver writes, which Gold then requires."""
GOLD_ROWS = {"eurostat_sector_year": 168, "eurostat_concentration_year": 10}
"""Rows of the Eurostat Gold models over those cubes; the World Bank models keep the lab's."""
STARTED = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)
FINISHED = datetime(2026, 12, 7, 12, 0, 1, 250000, tzinfo=UTC)
ENVIRONMENT = (
    "DPL_S3_BUCKET",
    "DPL_S3_ENDPOINT_URL",
    "AWS_DEFAULT_REGION",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "FORCE_COLOR",
    "PYTHON_COLORS",
)
"""Variables the commands read, and argparse's colour switches; unset while the commands run."""
DELETE = object()


def _digest(data: str | bytes) -> str:
    return hashlib.sha256(data.encode("utf-8") if isinstance(data, str) else data).hexdigest()


def _json(value: Any) -> bytes:
    return json.dumps(value).encode("utf-8")


def _plain(value: Any) -> Any:
    """``value`` with tuples as lists and paths as POSIX strings, as JSON would hold it."""
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    if isinstance(value, Path):
        return value.as_posix()
    return value


def _neutral(text: str, scratch: Path) -> str:
    """``text`` with the scratch directory as ``<scratch>`` and POSIX separators after it.

    Covers the directory's file URI and its plain, JSON-escaped and doubly escaped spellings
    (an exception's ``repr`` of a path inside JSON).
    """
    text = text.replace(scratch.as_uri(), "file:///<scratch>")
    for depth in (4, 2, 1):
        text = text.replace(str(scratch).replace("\\", "\\" * depth), "<scratch>")
    return re.sub(r"<scratch>[^\s'\"]*", lambda match: re.sub(r"\\+", "/", match[0]), text)


def _rewrite(path: Path, scratch: Path) -> None:
    """Give a receipt neutral paths and LF line ends (it is written in text mode)."""
    text = path.read_bytes().decode("utf-8").replace("\r\n", "\n")
    path.write_bytes(_neutral(text, scratch).encode("utf-8"))


def _outcome(function: Callable[[], Any], scratch: Path) -> str:
    """``ok``, or the class and message of what ``function()`` raised."""
    try:
        function()
    except Exception as error:
        return _neutral(f"{type(error).__name__}: {error}", scratch)
    return "ok"


def _returned(function: Callable[[], Any]) -> str:
    """The ``repr`` of what ``function()`` returned, or the class and message of what it raised."""
    try:
        return repr(function())
    except Exception as error:
        return f"{type(error).__name__}: {error}"


def _changed(document: Any, keys: tuple[Any, ...], value: Any = DELETE) -> Any:
    """A deep copy of ``document`` with the item at ``keys`` replaced, or removed."""
    copied = copy.deepcopy(document)
    target = copied
    for key in keys[:-1]:
        target = target[key]
    if value is DELETE:
        del target[keys[-1]]
    else:
        target[keys[-1]] = value
    return copied


@contextlib.contextmanager
def _patched(target: Any, **values: Any) -> Iterator[None]:
    saved = {name: getattr(target, name) for name in values}
    for name, value in values.items():
        setattr(target, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(target, name, value)


@contextlib.contextmanager
def _command_line() -> Iterator[None]:
    """Run commands as ``example-command``, without the variables they read, 80 columns wide.

    Python 3.14 argparse names a program "<python> <argv[0]>" when ``__main__`` has a module spec
    (a pytest.exe launcher, python -m pytest); without one it uses argv[0] alone, as when these
    values were frozen.
    """
    saved = {name: os.environ.pop(name) for name in ENVIRONMENT if name in os.environ}
    columns = os.environ.get("COLUMNS")
    os.environ["COLUMNS"] = "80"
    try:
        with (
            _patched(sys, argv=["example-command"]),
            _patched(sys.modules["__main__"], __spec__=None),
        ):
            yield
    finally:
        if columns is None:
            os.environ.pop("COLUMNS", None)
        else:
            os.environ["COLUMNS"] = columns
        os.environ.update(saved)


def _usage(text: str) -> str:
    """argparse's usage and error message on one line, with the choices it lists unquoted.

    Python 3.13 wraps usage at other points than 3.11 does, and stopped quoting the choices that
    an "invalid choice" error lists; the words are the parser's either way.
    """
    text = re.sub(r"\(choose from [^)]*\)", lambda match: match[0].replace("'", ""), text)
    return " ".join(text.split())


def _run(function: Callable[[], Any], scratch: Path) -> dict[str, Any]:
    """A command's exit status and output, its JSON parsed, its paths neutral, usage on one line."""
    out, err = io.StringIO(), io.StringIO()
    status: Any = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            function()
        except SystemExit as stop:
            status = stop.code
    stdout: Any = _neutral(out.getvalue(), scratch)
    with contextlib.suppress(ValueError):
        stdout = json.loads(stdout)
    stderr = _neutral(err.getvalue(), scratch)
    if stderr.startswith("usage: "):
        stderr = _usage(stderr)
    return {"status": status, "stdout": stdout, "stderr": stderr}


class _Clock:
    """Stands in for ``datetime``: runs start and finish at fixed times, alternately."""

    def __init__(self) -> None:
        self.calls = 0

    def now(self, tz: Any = None) -> datetime:
        self.calls += 1
        return FINISHED if self.calls % 2 == 0 else STARTED


class _Ids:
    """Stands in for ``uuid4``: run identifiers ``<prefix>00...01``, ``<prefix>00...02``, ..."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix
        self.count = 0

    def __call__(self) -> uuid.UUID:
        self.count += 1
        return uuid.UUID(f"{self.prefix}{self.count:0{32 - len(self.prefix)}x}")


class _Response(io.BytesIO):
    """A complete HTTP 200 response for one object."""

    def __init__(self, url: str, payload: bytes) -> None:
        super().__init__(payload)
        self.url = url
        self.status = 200
        self.headers = {"Content-Length": str(len(payload))}

    def geturl(self) -> str:
        return self.url


class _Opener:
    """Serves every pinned URL and records every request."""

    def __init__(self, payloads: dict[str, bytes]) -> None:
        self.payloads = payloads
        self.requests: list[Any] = []

    def open(self, request: Any, timeout: float) -> Any:
        self.requests.append(
            [request.full_url, request.get_method(), sorted(request.header_items()), timeout]
        )
        return _Response(request.full_url, self.payloads[request.full_url])


def _no_network(*handlers: Any) -> Any:
    raise AssertionError("HTTPS was opened")


def _world_bank(
    source_id: str | int,
    start: int,
    end: int,
    indicators: dict[str, tuple[str, float]],
    cells: dict[str, tuple[int, ...]],
) -> dict[str, bytes]:
    """The raw files of a World Bank snapshot; the first indicator's records span two pages."""
    files: dict[str, bytes] = {}
    coverage: dict[str, dict[str, int]] = {}
    for number, (indicator, (name, base)) in enumerate(sorted(indicators.items())):
        records: list[dict[str, Any]] = [
            {
                "indicator": {"id": indicator, "value": name},
                "country": {"id": country[:2], "value": country},
                "countryiso3code": country,
                "date": str(year),
                "value": None
                if (country, year) in NULL_CELLS
                else base * SCALE[country] * (year - start + 1) / 8,
                "unit": "",
                "obs_status": "",
                "decimal": 1,
            }
            for country, years in cells.items()
            for year in years
        ]
        size = 3 if number == 0 else 50
        pages = [records[index : index + size] for index in range(0, len(records), size)]
        for page, chunk in enumerate(pages, start=1):
            header = {
                "page": page,
                "pages": len(pages),
                "per_page": size,
                "total": len(records),
                "sourceid": str(source_id),
                "lastupdated": "2026-11-20",
            }
            files[f"raw/{indicator}.page-{page}.json"] = _json([header, chunk])
        files[f"raw/{indicator}.metadata.json"] = _json(
            [
                {"page": 1, "pages": 1, "per_page": "50", "total": 1},
                [{"id": indicator, "name": name, "source": {"id": str(source_id)}}],
            ]
        )
        observed = sum(record["value"] is not None for record in records)
        coverage[indicator] = {
            "records": len(records),
            "observed": observed,
            "explicit_nulls": len(records) - observed,
            "absent_cells": len(COUNTRIES) * (end - start + 1) - len(records),
        }
    files["raw/acquisition-manifest.json"] = _json(
        {
            "source_id": source_id,
            "start": start,
            "end": end,
            "countries": list(COUNTRIES),
            "coverage": coverage,
        }
    )
    return files


def _cube(
    label: str,
    dimensions: dict[str, tuple[str, ...]],
    cell: Callable[[dict[str, str]], dict[str, Any]],
    *,
    dense: bool = False,
) -> bytes:
    """A JSON-stat 2.0 cube: ``cell`` gives a coordinate's ``value`` (absent without one) and
    ``flag``. Category indices alternate between position maps and lists, as Eurostat's do."""
    names = list(dimensions)
    values: dict[str, Any] = {}
    status: dict[str, str] = {}
    for position, codes in enumerate(itertools.product(*dimensions.values())):
        answer = cell(dict(zip(names, codes, strict=True)))
        if "value" in answer:
            values[str(position)] = answer["value"]
        if answer.get("flag"):
            status[str(position)] = answer["flag"]
    size = math.prod(len(codes) for codes in dimensions.values())
    return _json(
        {
            "version": "2.0",
            "class": "dataset",
            "label": label,
            "source": "Example publisher",
            "updated": "2026-11-26",
            "id": names,
            "size": [len(codes) for codes in dimensions.values()],
            "dimension": {
                name: {
                    "label": name,
                    "category": {
                        "index": {code: index for index, code in enumerate(codes)}
                        if number % 2 == 0
                        else list(codes),
                        "label": {code: code for code in codes},
                    },
                }
                for number, (name, codes) in enumerate(dimensions.items())
            },
            "value": [values.get(str(index)) for index in range(size)] if dense else values,
            "status": status,
        }
    )


def _a10_gva(cell: dict[str, str]) -> dict[str, Any]:
    year, geo, sector = int(cell["time"]), cell["geo"], cell["nace_r2"]
    level = A10_SHARES[sector] * GEO_SCALE[geo] * (1 + (year - 2023) / 20)
    if cell["unit"] == "CLV20_MEUR":
        return {"value": level * 0.9} if geo == "PT" else {}
    if year == 2025 and sector in ("K", "L"):
        return {"flag": "c"}
    if (geo, sector, year) == ("NO", "TOTAL", 2024):
        return {"value": None, "flag": "na"}
    return {"value": level, "flag": "p" if year == 2025 else ""}


def _a10_hours(cell: dict[str, str]) -> dict[str, Any]:
    geo, sector = cell["geo"], cell["nace_r2"]
    if (geo, sector) == ("EU27_2020", "J"):
        return {}
    growth = 1 + (int(cell["time"]) - 2023) / 50
    return {
        "value": 40.0 * A10_SHARES[sector] * GEO_SCALE[geo] * growth,
        "flag": "e" if sector == "A" else "",
    }


def _a64_gva(cell: dict[str, str]) -> dict[str, Any]:
    year, geo, sector = int(cell["time"]), cell["geo"], cell["nace_r2"]
    if cell["unit"] == "CLV20_MEUR":
        return {"value": A64_SHARES[sector] * GEO_SCALE[geo] * 0.95} if year == 2024 else {}
    share = 110.0 if (geo, sector, year) == ("PT", "TOTAL", 2025) else A64_SHARES[sector]
    return {"value": share * GEO_SCALE[geo], "flag": "b" if sector == "U" else ""}


def _a64_hours(cell: dict[str, str]) -> dict[str, Any]:
    if cell["nace_r2"] in ("T", "U"):
        return {}
    return {"value": 30.0 * A64_SHARES[cell["nace_r2"]] * (1 + (int(cell["time"]) - 2024) / 25)}


A10_GVA = {
    "freq": ("A",),
    "unit": ("CP_MEUR", "CLV20_MEUR"),
    "na_item": ("B1G",),
    "nace_r2": A10_SECTORS,
    "geo": ("EU27_2020", "PT", "NO"),
    "time": ("2023", "2024", "2025"),
}
A10_HOURS = {
    "time": ("2023", "2024"),
    "geo": ("PT", "EU27_2020"),
    "nace_r2": A10_SECTORS,
    "na_item": ("EMP_DC",),
    "unit": ("THS_HW",),
    "freq": ("A",),
}
A64_GVA = {
    "freq": ("A",),
    "unit": ("CP_MEUR", "CLV20_MEUR"),
    "na_item": ("B1G",),
    "nace_r2": A64_SECTORS,
    "geo": ("EU27_2020", "PT"),
    "time": ("2024", "2025"),
}
A64_HOURS = {
    "freq": ("A",),
    "unit": ("THS_HW",),
    "na_item": ("EMP_DC",),
    "nace_r2": A64_SECTORS,
    "geo": ("PT",),
    "time": ("2024", "2025"),
}


def _snapshots() -> dict[str, dict[str, bytes]]:
    """The raw files of the four snapshots, by dataset; names are relative to the dataset."""
    return {
        WDI: _world_bank("2", 1995, 2025, WDI_INDICATORS, WDI_CELLS),
        CWON: _world_bank(59, 1995, 2020, CWON_INDICATORS, CWON_CELLS),
        A10: {
            "raw/nama_10_a10.json": _cube("nama_10_a10", A10_GVA, _a10_gva),
            "raw/nama_10_a10_e.json": _cube("nama_10_a10_e", A10_HOURS, _a10_hours),
            "raw/README.md": b"# Example\n\nA companion file: verified, never modelled.\n",
        },
        A64: {
            "raw/nama_10_a64.json": _cube("nama_10_a64", A64_GVA, _a64_gva, dense=True),
            "raw/nama_10_a64_e.json": _cube("nama_10_a64_e", A64_HOURS, _a64_hours),
        },
    }


def _layout(scratch: Path) -> SimpleNamespace:
    """Write the four handoffs and their independent pins; return every path the stages use.

    Silver and Gold nest a dataset ID, a commit and a manifest digest under their roots, so the
    roots have one-letter names: on Windows without long paths, a path has at most 259 characters.
    """
    snapshots = _snapshots()
    handoffs = scratch / "handoffs"
    handoffs.mkdir()
    pins: list[dict[str, Any]] = []
    payloads: dict[str, bytes] = {}
    for dataset, files in snapshots.items():
        commit = COMMITS[dataset]
        objects = []
        for name, payload in sorted(files.items()):
            path = f"datasets/{dataset}/{name}"
            sha = _digest(payload)
            uri = f"https://raw.githubusercontent.com/{REPOSITORY}/{commit}/{path}"
            payloads[uri] = payload
            objects.append(
                {
                    "source_path": path,
                    "source_uri": uri,
                    "sha256": sha,
                    "role": "raw",
                    "format": "json" if name.endswith(".json") else "markdown",
                    "storage_key": f"canonical/{dataset}/{sha}/{name}",
                    "size_bytes": len(payload),
                }
            )
        handoff = {
            "manifest_version": 1,
            "dataset_id": dataset,
            "title": f"Example snapshot {dataset}",
            "lifecycle_status": "active",
            "registry": {"repository": REPOSITORY, "commit": commit},
            "source": {
                "publisher": "Example publisher",
                "url": f"https://example.org/{dataset}",
                "snapshot": "2026-11-26",
                "retrieved_at": "2026-11-26",
            },
            "license": {
                "name": "CC-BY-4.0",
                "url": "https://creativecommons.org/licenses/by/4.0/",
                "redistribution": "allowed",
            },
            "citation": f"Example publisher, {dataset} (2026)",
            "local_bytes_verified": True,
            "checkout_identity_verified": True,
            "objects": objects,
        }
        (handoffs / f"{dataset}.json").write_bytes(json.dumps(handoff, indent=2).encode("utf-8"))
        keys = ("source_path", "sha256", "size_bytes")
        pins.append(
            {
                "dataset_id": dataset,
                "registry_commit": commit,
                "objects": [{key: item[key] for key in keys} for item in objects],
            }
        )
    sources = scratch / "sources.json"
    inventory = {
        "schema_version": 1,
        "registry_repository": REPOSITORY,
        "research_contract_commit": "4" * 40,
        "datasets": pins,
    }
    sources.write_bytes(json.dumps(inventory, indent=2).encode("utf-8"))
    return SimpleNamespace(
        snapshots=snapshots,
        payloads=payloads,
        handoffs=handoffs,
        sources=sources,
        store=scratch / "store",
        receipts=scratch / "receipts",
        summary=scratch / "bronze-summary.json",
        curated=scratch / "c",
        gold=scratch / "g",
    )


def constant_scenarios(modules: Any) -> dict[str, Any]:
    """The module constants that grains, identities, limits and refusals are built from."""
    bronze, decode, silver, gold = modules.bronze, modules.decode, modules.silver, modules.gold
    constants = {
        "bronze": [
            bronze.REPOSITORY,
            bronze.MAX_PLAN_BYTES,
            bronze.MAX_OBJECT_BYTES,
            bronze.MAX_TOTAL_BYTES,
        ],
        "decode": [
            decode.WDI,
            decode.CWON,
            decode.A10,
            decode.A64,
            decode.EUROSTAT,
            decode.WDI_UNITS,
            decode.CWON_UNITS,
            decode.COUNTRIES,
            decode.DIMENSIONS,
            decode.MAX_CELLS,
        ],
        "silver": [
            silver.MODEL_VERSION,
            silver.NULL_MARKER,
            silver.WORLD_BANK_COLUMNS,
            silver.EUROSTAT_COLUMNS,
            silver.WORLD_BANK_KEY,
            silver.EUROSTAT_KEY,
        ],
        "gold": [
            gold.MODEL_VERSION,
            gold.SILVER_VERSION,
            gold.HASH.pattern,
            gold.TABLE_DATASET,
            gold.MODELS,
            gold.SILVER_COUNTS,
        ],
    }
    return dict(_plain(constants))


def _raw(decode: Any, dataset: str, files: dict[str, bytes]) -> dict[str, Any]:
    return {
        name: decode.RawFile(f"datasets/{dataset}/{name}", _digest(payload), payload)
        for name, payload in files.items()
    }


def _rows(rows: list[Any], presence: int) -> dict[str, Any]:
    return {
        "rows": len(rows),
        "sha256": _digest(json.dumps(rows)),
        "presence": dict(sorted(Counter(row[presence] for row in rows).items())),
        "first": list(rows[0]),
        "first_observed": list(next(row for row in rows if row[presence] == "observed")),
        "last": list(rows[-1]),
    }


def _example_cube() -> dict[str, Any]:
    """The cube of the lab's tests/test_gdp_silver.py, in a different axis order from A10."""
    dimensions = {
        "unit": ["CP_MEUR", "CLV20_MEUR"],
        "geo": ["PT"],
        "nace_r2": ["C"],
        "na_item": ["B1G"],
        "freq": ["A"],
        "time": ["2000", "2001"],
    }
    return {
        "id": list(dimensions),
        "size": [len(codes) for codes in dimensions.values()],
        "dimension": {
            name: {"category": {"index": {code: i for i, code in enumerate(codes)}}}
            for name, codes in dimensions.items()
        },
        "value": {"0": 0, "1": None, "2": 1.25},
        "status": {"1": "u", "3": "p"},
    }


def decode_scenarios(modules: Any, layout: SimpleNamespace) -> dict[str, Any]:
    """Silver rows decoded from every synthetic source, and from the lab tests' example cube."""
    decode = modules.decode
    results: dict[str, Any] = {}
    for dataset in (WDI, CWON):
        files = _raw(decode, dataset, layout.snapshots[dataset])
        rows = list(decode.world_bank_rows(dataset, COMMITS[dataset], files))
        results[dataset] = _rows(rows, 11)
    for dataset, tables in ((A10, ("nama_10_a10", "nama_10_a10_e")), (A64, ("nama_10_a64",))):
        files = _raw(decode, dataset, layout.snapshots[dataset])
        for table in tables:
            rows = list(
                decode.eurostat_rows(dataset, COMMITS[dataset], table, files[f"raw/{table}.json"])
            )
            results[table] = _rows(rows, 9)
    files = _raw(decode, A64, layout.snapshots[A64])
    rows = list(
        decode.eurostat_rows(A64, COMMITS[A64], "nama_10_a64_e", files["raw/nama_10_a64_e.json"])
    )
    results["nama_10_a64_e"] = _rows(rows, 9)
    payload = _json(_example_cube())
    example = decode.RawFile("raw/nama_10_a10.json", _digest(payload), payload)
    results["example"] = [
        list(row) for row in decode.eurostat_rows(A10, "a" * 40, "nama_10_a10", example)
    ]
    return results


def decode_refusals(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, list[str]]:
    """What the World Bank and Eurostat decoders refuse, and how they say so."""
    decode = modules.decode
    commit = COMMITS[WDI]
    documents = {name: json.loads(payload) for name, payload in layout.snapshots[WDI].items()}
    first = "raw/NV.AGR.TOTL.ZS.page-1.json"

    def world_bank(changed: dict[str, Any], dataset: str = WDI) -> str:
        files = {
            name: decode.RawFile(name, _digest(_json(document)), _json(document))
            for name, document in changed.items()
        }
        return _outcome(lambda: list(decode.world_bank_rows(dataset, commit, files)), scratch)

    manifest = "raw/acquisition-manifest.json"
    metadata = "raw/NV.AGR.TOTL.ZS.metadata.json"
    record = (first, 1, 0)
    world_bank_cases = [
        world_bank(documents, "world-bank-other"),
        world_bank(_changed(documents, (manifest, "start"), 1996)),
        world_bank(_changed(documents, (manifest, "countries", 0))),
        world_bank(_changed(documents, (manifest, "coverage", "NY.GDP.PCAP.CD"), {})),
        world_bank(_changed(documents, (manifest, "source_id"), "59")),
        world_bank(_changed(documents, (manifest,))),
        world_bank(_changed(documents, (metadata, 1, 0, "id"), "NV.IND.TOTL.ZS")),
        world_bank(_changed(documents, (metadata, 1, 0, "source", "id"), "59")),
        world_bank(_changed(documents, (metadata, 1, 0, "name"), " ")),
        world_bank(_changed(documents, (first,))),
        world_bank(_changed(documents, (first, 0, "sourceid"), "59")),
        world_bank(_changed(documents, (first, 0, "pages"), 3)),
        world_bank(_changed(documents, (first, 0, "total"), "7")),
        world_bank(_changed(documents, (first, 0, "page"), "one")),
        world_bank(_changed(documents, (*record, "countryiso3code"), "XKX")),
        world_bank(_changed(documents, (*record, "countryiso3code"), "")),
        world_bank(_changed(documents, (*record, "date"), "1994")),
        world_bank(_changed(documents, (*record, "date"), "2O22")),
        world_bank(_changed(documents, (*record, "indicator", "id"), "NV.IND.TOTL.ZS")),
        world_bank(_changed(documents, (*record, "value"), True)),
        world_bank(_changed(documents, (*record, "value"), "1")),
        world_bank(_changed(documents, (*record, "value"), float("inf"))),
        world_bank(_changed(documents, (*record, "unit"), 1)),
        world_bank(_changed(documents, (*record, "decimal"), "one")),
        world_bank(_changed(documents, (first, 1, 1), documents[first][1][0])),
        world_bank(_changed(documents, (manifest, "coverage", "NV.AGR.TOTL.ZS", "observed"), 6)),
    ]
    cube = json.loads(layout.snapshots[A10]["raw/nama_10_a10.json"])

    def eurostat(changed: Any, dataset: str = A10, table: str = "nama_10_a10") -> str:
        file = decode.RawFile("raw/nama_10_a10.json", "0" * 64, _json(changed))
        return _outcome(lambda: list(decode.eurostat_rows(dataset, commit, table, file)), scratch)

    eurostat_cases = [
        eurostat(cube, WDI),
        eurostat(cube, A10, "nama_10_a64"),
        eurostat(_changed(cube, ("id", 0), "frequency")),
        eurostat(_changed(cube, ("id",), [*cube["id"], "s_adj"])),
        eurostat(_changed(cube, ("size", 0), 0)),
        eurostat(_changed(cube, ("size", 0), True)),
        eurostat(_changed(cube, ("size", 5), 200000)),
        eurostat(_changed(cube, ("dimension", "freq", "category", "index", "A"), 1)),
        eurostat(_changed(cube, ("dimension", "na_item", "category", "index"), {})),
        eurostat(_changed(cube, ("dimension", "unit", "category", "index", 1), "CP_MEUR")),
        eurostat(_changed(cube, ("dimension", "unit", "category", "index"), "CP_MEUR")),
        eurostat(_changed(cube, ("dimension", "geo", "category", "index", "NO"), 3)),
        eurostat(_changed(cube, ("value",), [1.0])),
        eurostat(_changed(cube, ("value",), 5)),
        eurostat(_changed(cube, ("value", "01"), 1.0)),
        eurostat(_changed(cube, ("value", "216"), 1.0)),
        eurostat(_changed(cube, ("value", "0"), True)),
        eurostat(_changed(cube, ("status", "0"), 2)),
        eurostat(_changed(cube, ("dimension", "freq", "category", "index"), {"Q": 0})),
        eurostat(_changed(cube, ("dimension", "time", "category", "index", 0), "1994")),
        eurostat(_changed(cube, ("dimension", "time", "category", "index", 0), "20x3")),
    ]
    return {"world_bank": world_bank_cases, "eurostat": eurostat_cases}


def bronze_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """The committed inventory, then preview, apply and verified replay of the synthetic batch."""
    bronze, fetch, handoff = modules.bronze, modules.fetch, modules.handoff
    results: dict[str, Any] = {}
    pins = bronze.read_sources(modules.sources)
    results["inventory"] = {
        "datasets": [
            [pin.dataset_id, pin.commit, len(pin.objects), sum(o.size_bytes for o in pin.objects)]
            for pin in pins
        ],
        "bytes": sum(item.size_bytes for pin in pins for item in pin.objects),
        "sha256": _digest(json.dumps(_plain([asdict(pin) for pin in pins]))),
    }
    prepared = bronze.prepare_batch(bronze.read_sources(layout.sources), layout.handoffs)
    results["plan"] = [
        {
            "dataset_id": item.pin.dataset_id,
            "manifest": item.manifest_path.name,
            "manifest_sha256": item.manifest_sha256,
            "objects": len(item.pin.objects),
            "options": _plain(asdict(item.options)),
        }
        for item in prepared
    ]
    batch = [
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--root",
        str(layout.store),
        "--receipt-dir",
        str(layout.receipts),
    ]
    opener = _Opener(layout.payloads)
    clock, ids = _Clock(), _Ids("b")
    with _command_line():
        results["preview"] = _run(partial(bronze.main, [*batch, "--backend", "s3"]), scratch)
        results["preview_wrote"] = [layout.store.exists(), layout.receipts.exists()]
        with _patched(handoff, datetime=clock, uuid4=ids):
            with _patched(fetch, build_opener=lambda *handlers: opener):
                results["apply"] = _run(partial(bronze.main, [*batch, "--apply"]), scratch)
            with _patched(fetch, build_opener=_no_network):
                results["replay"] = _run(partial(bronze.main, [*batch, "--apply"]), scratch)
        results["incomplete"] = _run(
            partial(bronze.main, [*batch, "--apply", "--backend", "s3"]), scratch
        )
        local = bronze._store(argparse.Namespace(backend="local", root=layout.store))
        results["stores"] = [
            [type(local).__name__, _neutral(str(local.root), scratch)],
            _outcome(
                partial(
                    bronze._store,
                    argparse.Namespace(
                        backend="s3",
                        bucket=None,
                        endpoint_url=None,
                        region=None,
                        key_prefix="research/raw",
                    ),
                ),
                scratch,
            ),
        ]
    results["requests"] = {
        "count": len(opener.requests),
        "sha256": _digest(json.dumps(opener.requests)),
        "first": opener.requests[0],
    }
    stored = sorted(path for path in layout.store.rglob("*") if path.is_file())
    listing = [
        [path.relative_to(layout.store).as_posix(), _digest(path.read_bytes())] for path in stored
    ]
    results["stored"] = {"objects": len(listing), "sha256": _digest(json.dumps(listing))}
    receipts = sorted(layout.receipts.glob("*.json"))
    for path in receipts:
        _rewrite(path, scratch)
    results["receipts"] = {path.name: _digest(path.read_bytes()) for path in receipts}
    for name in ("apply", "replay"):
        run_id = results[name]["stdout"]["datasets"][3]["run_id"]
        receipt = layout.receipts / f"registry_handoff_ingestion_{run_id}.json"
        results[f"{name}_receipt"] = json.loads(receipt.read_bytes())
    layout.summary.write_bytes(_json(results["replay"]["stdout"]))
    return results


def bronze_refusals(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """What the source inventory, the handoffs and the batch command refuse."""
    bronze, fetch = modules.bronze, modules.fetch
    inventory = json.loads(layout.sources.read_bytes())
    path = scratch / "refusal-sources.json"

    def sources(document: Any) -> str:
        path.write_bytes(document if isinstance(document, bytes) else _json(document))
        return _outcome(partial(bronze.read_sources, path), scratch)

    objects = ("datasets", 0, "objects")
    budget = [
        {
            "source_path": f"datasets/{A64}/raw/part-{n}.json",
            "sha256": "0" * 64,
            "size_bytes": bronze.MAX_OBJECT_BYTES,
        }
        for n in range(5)
    ]
    source_cases = [
        sources(_changed(inventory, ("schema_version",), 2)),
        sources(_changed(inventory, ("registry_repository",), "example-owner/example-registry")),
        sources(_changed(inventory, ("datasets",), [])),
        sources(_changed(inventory, ("datasets", 0), "dataset")),
        sources(_changed(inventory, ("datasets", 0, "dataset_id"), "Example_Dataset")),
        sources(_changed(inventory, ("datasets", 1, "dataset_id"), WDI)),
        sources(_changed(inventory, ("datasets", 0, "registry_commit"), "1" * 39)),
        sources(_changed(inventory, objects, [])),
        sources(_changed(inventory, objects, inventory["datasets"][0]["objects"] * 15)),
        sources(_changed(inventory, (*objects, 0), "object")),
        sources(_changed(inventory, (*objects, 0, "source_path"), f"datasets/{CWON}/raw/x.json")),
        sources(
            _changed(
                inventory,
                (*objects, 1, "source_path"),
                inventory["datasets"][0]["objects"][0]["source_path"],
            )
        ),
        sources(_changed(inventory, (*objects, 0, "sha256"), "A" * 64)),
        sources(_changed(inventory, (*objects, 0, "size_bytes"), True)),
        sources(_changed(inventory, (*objects, 0, "size_bytes"), -1)),
        sources(_changed(inventory, (*objects, 0, "size_bytes"), bronze.MAX_OBJECT_BYTES + 1)),
        sources(_changed(inventory, ("datasets", 3, "objects"), budget)),
        sources([inventory]),
        sources(b"{" + b" " * bronze.MAX_PLAN_BYTES + b"}"),
        sources(b"not json"),
    ]
    pins = bronze.read_sources(layout.sources)
    handoff = json.loads((layout.handoffs / f"{A10}.json").read_bytes())
    item = handoff["objects"][0]
    changed_sha = _digest(b"changed")
    changed_item = item | {
        "sha256": changed_sha,
        "storage_key": item["storage_key"].replace(item["sha256"], changed_sha),
    }

    def handoffs(document: Any) -> str:
        directory = scratch / f"refusal-handoffs-{len(handoff_cases)}"
        shutil.copytree(layout.handoffs, directory)
        target = directory / f"{A10}.json"
        if document is DELETE:
            target.unlink()
        else:
            target.write_bytes(_json(document))
        return _outcome(partial(bronze.prepare_batch, pins, directory), scratch)

    handoff_cases: list[str] = []
    for document in (
        _changed(handoff, ("local_bytes_verified",), False),
        _changed(handoff, ("checkout_identity_verified",)),
        _changed(handoff, ("objects", 0), changed_item),
        _changed(handoff, ("objects", 0, "size_bytes"), item["size_bytes"] + 1),
        _changed(handoff, ("objects",), handoff["objects"][1:]),
        _changed(handoff, ("registry", "commit"), "9" * 40),
        DELETE,
    ):
        handoff_cases.append(handoffs(document))
    # A handoff that changes after its preflight is refused before any request.
    source = bronze.prepare_batch(pins, layout.handoffs)[2]
    changed = scratch / "refusal-changed"
    shutil.copytree(layout.handoffs, changed)
    manifest = changed / source.manifest_path.name
    manifest.write_bytes(manifest.read_bytes() + b"\n")
    moved = type(source)(source.pin, manifest, source.manifest_sha256, source.options)
    with _patched(fetch, build_opener=_no_network):
        execute = _outcome(
            partial(
                bronze.execute_batch,
                (moved,),
                modules.LocalBlobStore(scratch / "refusal-store"),
                scratch / "refusal-receipts",
            ),
            scratch,
        )
    batch = ["--sources", str(layout.sources), "--handoff-dir", str(layout.handoffs)]
    with _command_line():
        commands = [
            _run(
                partial(bronze.main, ["--sources", str(scratch / "missing.json"), *batch[2:]]),
                scratch,
            ),
            _run(partial(bronze.main, batch[:2]), scratch),
            _run(partial(bronze.main, [*batch, "--backend", "gcs"]), scratch),
            _run(partial(bronze.main, [*batch, "--appl"]), scratch),
        ]
    return {
        "sources": source_cases,
        "handoffs": handoff_cases,
        "execute": execute,
        "commands": commands,
    }


def silver_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """Receipt binding, preview, apply and replay of Silver over the verified Bronze batch."""
    silver, cli = modules.silver, modules.silver_cli
    results: dict[str, Any] = {}
    prepared = silver.prepare_silver(
        layout.sources, layout.handoffs, layout.summary, layout.receipts
    )
    results["prepare"] = [
        {
            "dataset_id": item.plan.dataset_id,
            "registry_commit": item.plan.commit,
            "manifest_sha256": item.manifest_sha256,
            "receipt_sha256": item.receipt_sha256,
            "run_id": item.run_id,
            "objects": len(item.plan.objects),
        }
        for item in prepared
    ]
    files = silver.verified_files(prepared[2], modules.LocalBlobStore(layout.store))
    results["verified_files"] = {
        name: [file.path, file.sha256, len(file.payload)] for name, file in sorted(files.items())
    }
    arguments = [
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--bronze-summary",
        str(layout.summary),
        "--receipt-dir",
        str(layout.receipts),
        "--root",
        str(layout.store),
        "--output-root",
        str(layout.curated),
    ]
    with _command_line():
        results["preview"] = _run(partial(cli.main, arguments), scratch)
        results["preview_wrote"] = layout.curated.exists()
        with _patched(silver, datetime=_Clock(), uuid4=_Ids("c")):
            results["apply"] = _run(partial(cli.main, [*arguments, "--apply"]), scratch)
            results["replay"] = _run(partial(cli.main, [*arguments, "--apply"]), scratch)
    receipts = sorted((layout.curated / "manifests").glob("*.json"))
    for path in receipts:
        _rewrite(path, scratch)
    results["receipts"] = {path.name: _digest(path.read_bytes()) for path in receipts}
    results["receipt"] = json.loads(receipts[-1].read_bytes())
    layout.silver_receipt = receipts[-1]
    return results


def silver_refusals(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """What Silver refuses: summaries and receipts that differ from the handoffs, changed bytes."""
    silver, cli = modules.silver, modules.silver_cli
    summary = json.loads(layout.summary.read_bytes())
    name = f"registry_handoff_ingestion_{summary['datasets'][0]['run_id']}.json"
    receipt = json.loads((layout.receipts / name).read_bytes())

    def prepare(changed_summary: Any, changed_receipt: Any) -> str:
        directory = scratch / f"silver-refusal-{len(prepare_cases)}"
        receipts = directory / "receipts"
        shutil.copytree(layout.receipts, receipts)
        path = directory / "summary.json"
        path.write_bytes(_json(summary if changed_summary is None else changed_summary))
        if changed_receipt is DELETE:
            (receipts / name).unlink()
        elif changed_receipt is not None:
            (receipts / name).write_bytes(_json(changed_receipt))
        return _outcome(
            partial(silver.prepare_silver, layout.sources, layout.handoffs, path, receipts),
            scratch,
        )

    prepare_cases: list[str] = []
    entry = ("datasets", 0)
    for changed_summary, changed_receipt in (
        (_changed(summary, ("operation",), "gdp_resilience_ingestion_plan"), None),
        (_changed(summary, ("datasets",), {}), None),
        (_changed(summary, ("datasets", 3)), None),
        (_changed(summary, (*entry, "run_id"), "XYZ"), None),
        (_changed(summary, (*entry, "manifest_sha256"), "0" * 64), None),
        (_changed(summary, (*entry, "bytes_verified"), 1), None),
        (None, _changed(receipt, ("status",), "failed")),
        (None, _changed(receipt, ("registry", "commit"), "9" * 40)),
        (None, _changed(receipt, ("objects", 0))),
        (None, _changed(receipt, ("objects", 0, "sha256"), "0" * 64)),
        (None, _changed(receipt, ("objects", 0, "status"), "skipped")),
        (None, _changed(receipt, ("files_reused",), 0)),
        (None, DELETE),
    ):
        prepare_cases.append(prepare(changed_summary, changed_receipt))
    store = modules.LocalBlobStore(layout.store)
    prepared = silver.prepare_silver(
        layout.sources, layout.handoffs, layout.summary, layout.receipts
    )
    tampered_root = scratch / "silver-tampered-store"
    shutil.copytree(layout.store, tampered_root)
    tampered = modules.LocalBlobStore(tampered_root)
    tampered.put_bytes(prepared[3].plan.objects[0].storage_key, b"tampered")
    differs = scratch / "sd"
    first = prepared[0]
    destination = differs.joinpath(
        "silver", "gdp-resilience", "v1", WDI, first.plan.commit, first.manifest_sha256
    )
    destination.mkdir(parents=True)
    (destination / "wdi_observations.parquet").write_bytes(b"not the table")
    curate_cases = [
        _outcome(partial(silver.verified_files, prepared[3], tampered), scratch),
        _outcome(
            partial(silver.curate_silver, prepared, tampered, scratch / "st"),
            scratch,
        ),
        _outcome(partial(silver.curate_silver, prepared, store, differs), scratch),
    ]
    arguments = [
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--bronze-summary",
        str(layout.summary),
        "--receipt-dir",
        str(layout.receipts),
        "--output-root",
        str(scratch / "silver-commands"),
    ]
    missing = ["--bronze-summary", str(scratch / "missing.json")]
    with _command_line():
        commands = [
            _run(partial(cli.main, [*arguments, *missing]), scratch),
            _run(partial(cli.main, [*arguments, "--root", str(scratch / "missing")]), scratch),
            _run(
                partial(cli.main, [*arguments, "--apply", "--root", str(scratch / "missing")]),
                scratch,
            ),
            _run(partial(cli.main, [*arguments, "--apply", "--root", str(tampered_root)]), scratch),
            _run(partial(cli.main, [*arguments, "--apply", "--backend", "s3"]), scratch),
            _run(partial(cli.main, arguments[:4]), scratch),
        ]
    return {"prepare": prepare_cases, "curate": curate_cases, "commands": commands}


def parquet_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """``write_parquet`` over the lab tests' example cube: bytes, rows read back and refusals."""
    decode, silver = modules.decode, modules.silver
    payload = _json(_example_cube())
    file = decode.RawFile("raw/nama_10_a10.json", _digest(payload), payload)
    rows = list(decode.eurostat_rows(A10, "a" * 40, "nama_10_a10", file))
    columns, key = silver.EUROSTAT_COLUMNS, silver.EUROSTAT_KEY
    marker = (*rows[0][:-4], "__DPL_SILVER_NULL__", *rows[0][-3:])
    path = scratch / "observations.parquet"
    connection = silver._connect()
    try:
        connection.execute("SET threads=1")
        count = silver.write_parquet(connection, rows, columns, key, path)
        read = connection.execute(
            "SELECT * FROM read_parquet(?) ORDER BY source_position", [str(path)]
        ).fetchall()
        refusals = [
            _outcome(
                partial(silver.write_parquet, connection, rows_, columns, key, target), scratch
            )
            for rows_, target in (
                ([*rows, rows[0]], scratch / "duplicate.parquet"),
                ([rows[0][:-1]], scratch / "short.parquet"),
                ([marker], scratch / "marker.parquet"),
                ([], scratch / "empty.parquet"),
            )
        ]
    finally:
        connection.close()
    return {
        "rows": count,
        "parquet_sha256": _digest(path.read_bytes()),
        "staged_csv_sha256": _digest(path.with_suffix(".csv").read_bytes()),
        "read": [list(row) for row in read],
        "refusals": refusals,
    }


@contextlib.contextmanager
def _eurostat_rows(modules: Any, rows: dict[str, int] | None = None) -> Iterator[None]:
    """Give Gold the row counts of the small Eurostat cubes; its SQL and grains stay its own."""
    gold, counts = modules.gold, rows or GOLD_ROWS
    models = {
        table: (sql, grain, counts.get(table, expected))
        for table, (sql, grain, expected) in gold.MODELS.items()
    }
    silver_counts = {**gold.SILVER_COUNTS, **EUROSTAT_ROWS}
    with (
        _patched(gold, MODELS=models, SILVER_COUNTS=silver_counts),
        _patched(modules.gold_cli, MODELS=models),
    ):
        yield


def gold_scenarios(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """The vintage identity, then preview, apply and replay of Gold over the Silver replay."""
    gold, cli = modules.gold, modules.gold_cli
    results: dict[str, Any] = {}
    silver_root = layout.curated / "silver"
    arguments = [
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--silver-receipt",
        str(layout.silver_receipt),
        "--silver-root",
        str(silver_root),
        "--output-root",
        str(layout.gold),
    ]
    with _eurostat_rows(modules):
        plan = gold.prepare_gold(
            layout.sources, layout.handoffs, layout.silver_receipt, silver_root
        )
        results["prepare"] = {
            "vintage_sha256": plan.vintage_sha256,
            "receipt_sha256": plan.receipt_sha256,
            "silver_run_id": plan.silver_run_id,
            "inputs": [
                [
                    item.table,
                    item.dataset_id,
                    item.registry_commit,
                    item.manifest_sha256,
                    item.sha256,
                    item.rows,
                    _neutral(str(item.path), scratch),
                    _digest(json.dumps(item.raw_pins)),
                ]
                for item in plan.inputs
            ],
            "attribution": _plain(list(plan.attribution)),
        }
        with _command_line():
            results["preview"] = _run(partial(cli.main, arguments), scratch)
            results["preview_wrote"] = layout.gold.exists()
            with _patched(gold, datetime=_Clock(), uuid4=_Ids("d")):
                results["apply"] = _run(partial(cli.main, [*arguments, "--apply"]), scratch)
                results["replay"] = _run(partial(cli.main, [*arguments, "--apply"]), scratch)
    receipts = sorted((layout.gold / "manifests").glob("*.json"))
    for path in receipts:
        _rewrite(path, scratch)
    results["receipts"] = {path.name: _digest(path.read_bytes()) for path in receipts}
    results["receipt"] = json.loads(receipts[0].read_bytes())
    return results


def gold_refusals(modules: Any, scratch: Path, layout: SimpleNamespace) -> dict[str, Any]:
    """What Gold refuses: Silver receipts that differ from the pins, changed tables and drift."""
    gold, cli = modules.gold, modules.gold_cli
    silver_root = layout.curated / "silver"
    receipt = json.loads(layout.silver_receipt.read_bytes())
    path = scratch / "refusal-silver-receipt.json"

    def prepare(document: Any) -> str:
        path.write_bytes(_json(document))
        return _outcome(
            partial(gold.prepare_gold, layout.sources, layout.handoffs, path, silver_root), scratch
        )

    tampered = scratch / "t"
    differs = scratch / "gd"
    with _eurostat_rows(modules):
        prepare_cases = [
            prepare(_changed(receipt, ("pipeline_name",), "gdp_resilience_gold")),
            prepare(_changed(receipt, ("status",), "failed")),
            prepare(_changed(receipt, ("schema_version",), 2)),
            prepare(_changed(receipt, ("model_version",), 2)),
            prepare(_changed(receipt, ("run_id",), "c" * 31)),
            prepare(_changed(receipt, ("inputs",))),
            prepare(_changed(receipt, ("inputs",), {})),
            prepare(_changed(receipt, ("outputs", 5))),
            prepare(_changed(receipt, ("inputs", 0, "registry_commit"), "9" * 40)),
            prepare(_changed(receipt, ("inputs", 0, "objects_verified"), 0)),
            prepare(_changed(receipt, ("inputs", 0, "bronze_receipt_sha256"), "B" * 64)),
            prepare(_changed(receipt, ("outputs", 0, "rows"), 8185)),
            prepare(_changed(receipt, ("outputs", 0, "status"), "failed")),
            prepare(_changed(receipt, ("outputs", 0, "dataset_id"), CWON)),
            prepare(_changed(receipt, ("outputs", 0, "sha256"), "b" * 63)),
        ]
        plan = gold.prepare_gold(
            layout.sources, layout.handoffs, layout.silver_receipt, silver_root
        )
        shutil.copytree(silver_root, tampered)
        cwon = next(item for item in plan.inputs if item.table == "cwon_observations")
        (tampered / cwon.path.relative_to(silver_root)).write_bytes(b"tampered")
        changed = gold.prepare_gold(
            layout.sources, layout.handoffs, layout.silver_receipt, tampered
        )
        destination = differs.joinpath("gold", "gdp-resilience", "v1", plan.vintage_sha256)
        destination.mkdir(parents=True)
        (destination / "country_economy_year.parquet").write_bytes(b"not the table")
        materialize_cases = [
            _outcome(partial(gold.materialize_gold, changed, scratch / "gold-tampered"), scratch),
            _outcome(partial(gold.materialize_gold, plan, differs), scratch),
        ]
    with _eurostat_rows(modules, {**GOLD_ROWS, "eurostat_sector_year": 169}):
        materialize_cases.append(
            _outcome(partial(gold.materialize_gold, plan, scratch / "gold-coverage"), scratch)
        )
    arguments = [
        "--sources",
        str(layout.sources),
        "--handoff-dir",
        str(layout.handoffs),
        "--silver-receipt",
        str(layout.silver_receipt),
        "--output-root",
        str(scratch / "gold-commands"),
    ]
    with _eurostat_rows(modules), _command_line():
        commands = [
            _run(
                partial(cli.main, [*arguments, "--silver-receipt", str(scratch / "missing.json")]),
                scratch,
            ),
            _run(
                partial(cli.main, [*arguments, "--silver-root", str(tampered), "--apply"]), scratch
            ),
            _run(partial(cli.main, arguments[:4]), scratch),
        ]
    return {"prepare": prepare_cases, "materialize": materialize_cases, "commands": commands}


def gold_helpers(modules: Any, scratch: Path) -> dict[str, Any]:
    """The digests Gold identities are made of, and the SQL models its receipts record."""
    gold = modules.gold
    small, large = scratch / "small.bin", scratch / "large.bin"
    small.write_bytes(b"example\r\n")
    large.write_bytes(bytes(range(256)) * 9000)
    hashes = ("a" * 64, "A" * 64, "a" * 63, " " + "a" * 64, 64, None)
    return {
        "digest": [gold.digest(b""), gold.digest(b"example\r\n")],
        "fingerprint": [
            _returned(partial(gold.fingerprint, path))
            for path in (small, large, scratch, scratch / "missing.bin")
        ],
        "hash": [_returned(partial(gold._hash, value)) for value in hashes],
        "models": {
            table: [len(sql), gold.digest(sql.encode())] for table, sql in gold._models().items()
        },
    }


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario in order: each stage reads what the stage before it wrote."""
    scratch = scratch.resolve()
    layout = _layout(scratch)
    return {
        "constants": constant_scenarios(modules),
        "decode": decode_scenarios(modules, layout),
        "decode_refusals": decode_refusals(modules, scratch, layout),
        "bronze": bronze_scenarios(modules, scratch, layout),
        "bronze_refusals": bronze_refusals(modules, scratch, layout),
        "silver": silver_scenarios(modules, scratch, layout),
        "silver_refusals": silver_refusals(modules, scratch, layout),
        "parquet": parquet_scenarios(modules, scratch),
        "gold": gold_scenarios(modules, scratch, layout),
        "gold_refusals": gold_refusals(modules, scratch, layout),
        "gold_helpers": gold_helpers(modules, scratch),
    }


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "bronze": {
        "apply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "datasets": [
                    {
                        "bytes_verified": 14143,
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "files_published": 18,
                        "files_reused": 0,
                        "manifest_sha256": (
                            "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000001.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000001",
                    },
                    {
                        "bytes_verified": 10617,
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "files_published": 16,
                        "files_reused": 0,
                        "manifest_sha256": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000002.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000002",
                    },
                    {
                        "bytes_verified": 5524,
                        "dataset_id": "eurostat-services-energy-time",
                        "files_published": 3,
                        "files_reused": 0,
                        "manifest_sha256": (
                            "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000003.json"
                        ),
                        "registry_commit": "2222222222222222222222222222222222222222",
                        "run_id": "b0000000000000000000000000000003",
                    },
                    {
                        "bytes_verified": 4626,
                        "dataset_id": "eurostat-services-relative-prices",
                        "files_published": 2,
                        "files_reused": 0,
                        "manifest_sha256": (
                            "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000004.json"
                        ),
                        "registry_commit": "3333333333333333333333333333333333333333",
                        "run_id": "b0000000000000000000000000000004",
                    },
                ],
                "operation": "gdp_resilience_ingestion",
            },
        },
        "apply_receipt": {
            "bytes_verified": 4626,
            "citation": "Example publisher, eurostat-services-relative-prices (2026)",
            "created_at": "2026-12-07T12:00:01.250000+00:00",
            "dataset_id": "eurostat-services-relative-prices",
            "duration_seconds": 1.25,
            "fetch_statistics": {
                "attempts": 2,
                "cached_bytes": 0,
                "cached_objects": 0,
                "downloaded_bytes": 4626,
                "retries": 0,
            },
            "files_published": 2,
            "files_reused": 0,
            "license_name": "CC-BY-4.0",
            "license_url": "https://creativecommons.org/licenses/by/4.0/",
            "lifecycle_status": "active",
            "manifest_sha256": "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b",
            "manifest_version": 1,
            "objects": [
                {
                    "destination_uri": (
                        "file:///<scratch>/store/canonical/eurostat-services-relative-pri"
                        "ces/3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ff"
                        "a7f0/raw/nama_10_a64.json"
                    ),
                    "format": "json",
                    "role": "raw",
                    "sha256": "3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ffa7f0",
                    "size_bytes": 2649,
                    "source_path": (
                        "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json"
                    ),
                    "source_transport": "https",
                    "source_uri": (
                        "https://raw.githubusercontent.com/DiogoRibeiro7/data/33333333333"
                        "33333333333333333333333333333/datasets/eurostat-services-relativ"
                        "e-prices/raw/nama_10_a64.json"
                    ),
                    "status": "published",
                    "storage_key": (
                        "canonical/eurostat-services-relative-prices/3669c30324fbfd34ec47"
                        "632c6124de6848c804e8d9e08651028a7d7836ffa7f0/raw/nama_10_a64.json"
                    ),
                },
                {
                    "destination_uri": (
                        "file:///<scratch>/store/canonical/eurostat-services-relative-pri"
                        "ces/302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f48977"
                        "8a4b/raw/nama_10_a64_e.json"
                    ),
                    "format": "json",
                    "role": "raw",
                    "sha256": "302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b",
                    "size_bytes": 1977,
                    "source_path": (
                        "datasets/eurostat-services-relative-prices/raw/nama_10_a64_e.json"
                    ),
                    "source_transport": "https",
                    "source_uri": (
                        "https://raw.githubusercontent.com/DiogoRibeiro7/data/33333333333"
                        "33333333333333333333333333333/datasets/eurostat-services-relativ"
                        "e-prices/raw/nama_10_a64_e.json"
                    ),
                    "status": "published",
                    "storage_key": (
                        "canonical/eurostat-services-relative-prices/302b4a0e851f2a5a442d"
                        "0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b/raw/nama_10_a64_e.json"
                    ),
                },
            ],
            "pipeline_name": "registry_handoff_ingestion",
            "plan_locally_verified": True,
            "registry": {
                "commit": "3333333333333333333333333333333333333333",
                "repository": "DiogoRibeiro7/data",
            },
            "run_id": "b0000000000000000000000000000004",
            "source": {
                "publisher": "Example publisher",
                "retrieved_at": "2026-11-26",
                "snapshot": "2026-11-26",
                "url": "https://example.org/eurostat-services-relative-prices",
            },
            "source_transport": "https_or_verified_store",
            "started_at": "2026-12-07T12:00:00+00:00",
            "status": "success",
            "title": "Example snapshot eurostat-services-relative-prices",
        },
        "incomplete": {
            "status": 1,
            "stderr": "",
            "stdout": {
                "error": {
                    "code": "ingestion_error",
                    "message": "Batch incomplete.",
                },
            },
        },
        "inventory": {
            "bytes": 8518600,
            "datasets": [
                [
                    "world-bank-wdi-gdp-resilience-2026-11-26",
                    "ce3cc0995411c124534408e2086772275ee2c7c8",
                    25,
                    1995469,
                ],
                [
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "ce3cc0995411c124534408e2086772275ee2c7c8",
                    16,
                    1540414,
                ],
                [
                    "eurostat-services-energy-time",
                    "6911646f783bad0475e5942b1e043169e4e5cb02",
                    7,
                    1345062,
                ],
                [
                    "eurostat-services-relative-prices",
                    "61f630990532bd6bcf6793621d6646d50be23d5c",
                    5,
                    3637655,
                ],
            ],
            "sha256": "f4c76ca1bf6c8c38e3d86a3ffc6149989b077ac016191ff5c5068b27965acf74",
        },
        "plan": [
            {
                "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                "manifest": "world-bank-wdi-gdp-resilience-2026-11-26.json",
                "manifest_sha256": (
                    "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                ),
                "objects": 18,
                "options": {
                    "commit": "1111111111111111111111111111111111111111",
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "max_attempts": 3,
                    "max_object_bytes": 16777216,
                    "max_total_bytes": 67108864,
                    "repository": "DiogoRibeiro7/data",
                    "retry_delay_seconds": 1,
                    "reuse_verified": True,
                    "timeout_seconds": 30,
                },
            },
            {
                "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "manifest": "world-bank-cwon-2024-gdp-resilience-2026-11-26.json",
                "manifest_sha256": (
                    "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                ),
                "objects": 16,
                "options": {
                    "commit": "1111111111111111111111111111111111111111",
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "max_attempts": 3,
                    "max_object_bytes": 16777216,
                    "max_total_bytes": 67108864,
                    "repository": "DiogoRibeiro7/data",
                    "retry_delay_seconds": 1,
                    "reuse_verified": True,
                    "timeout_seconds": 30,
                },
            },
            {
                "dataset_id": "eurostat-services-energy-time",
                "manifest": "eurostat-services-energy-time.json",
                "manifest_sha256": (
                    "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                ),
                "objects": 3,
                "options": {
                    "commit": "2222222222222222222222222222222222222222",
                    "dataset_id": "eurostat-services-energy-time",
                    "max_attempts": 3,
                    "max_object_bytes": 16777216,
                    "max_total_bytes": 67108864,
                    "repository": "DiogoRibeiro7/data",
                    "retry_delay_seconds": 1,
                    "reuse_verified": True,
                    "timeout_seconds": 30,
                },
            },
            {
                "dataset_id": "eurostat-services-relative-prices",
                "manifest": "eurostat-services-relative-prices.json",
                "manifest_sha256": (
                    "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                ),
                "objects": 2,
                "options": {
                    "commit": "3333333333333333333333333333333333333333",
                    "dataset_id": "eurostat-services-relative-prices",
                    "max_attempts": 3,
                    "max_object_bytes": 16777216,
                    "max_total_bytes": 67108864,
                    "repository": "DiogoRibeiro7/data",
                    "retry_delay_seconds": 1,
                    "reuse_verified": True,
                    "timeout_seconds": 30,
                },
            },
        ],
        "preview": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "backend": "s3",
                "datasets": [
                    {
                        "bytes": 14143,
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "manifest_sha256": (
                            "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                        ),
                        "objects": 18,
                        "registry_commit": "1111111111111111111111111111111111111111",
                    },
                    {
                        "bytes": 10617,
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "manifest_sha256": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "objects": 16,
                        "registry_commit": "1111111111111111111111111111111111111111",
                    },
                    {
                        "bytes": 5524,
                        "dataset_id": "eurostat-services-energy-time",
                        "manifest_sha256": (
                            "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                        ),
                        "objects": 3,
                        "registry_commit": "2222222222222222222222222222222222222222",
                    },
                    {
                        "bytes": 4626,
                        "dataset_id": "eurostat-services-relative-prices",
                        "manifest_sha256": (
                            "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                        ),
                        "objects": 2,
                        "registry_commit": "3333333333333333333333333333333333333333",
                    },
                ],
                "operation": "gdp_resilience_ingestion_plan",
            },
        },
        "preview_wrote": [
            False,
            False,
        ],
        "receipts": {
            "registry_handoff_ingestion_b0000000000000000000000000000001.json": (
                "6ff0fda4af370483394f8d9ac8bf2ad1bec101a14e81d7caf18a0d4835681319"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000002.json": (
                "454638adf41d282da1197049eb5e77ec04353eb335eae2855251d41ce6dd0432"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000003.json": (
                "b6ee8c12fb19f24a547b9934bc7b235c37db915bc0505d8da88e1cda9d8c548c"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000004.json": (
                "c4d91ddbe51fc9a11899894aea60d179fc4fcb3a5aebc0f94b81b0749c2f7a2d"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000005.json": (
                "77f13851ffa666da9b6a3672a98c53ef7c76d206199d0398005b59673249ee9f"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000006.json": (
                "85b782c24d3fe02da88007ebc795824ccfdc6871a2cd1020e86505d62c767f09"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000007.json": (
                "0a7fb9d13c84bbc34314caec5da6da98b95e4ca8cc24a8c4851bd3c1fb872632"
            ),
            "registry_handoff_ingestion_b0000000000000000000000000000008.json": (
                "84ec3141541d885639c830c61b3356f64ce3be835696e78b986d9d775a8912f1"
            ),
        },
        "replay": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "datasets": [
                    {
                        "bytes_verified": 14143,
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "files_published": 0,
                        "files_reused": 18,
                        "manifest_sha256": (
                            "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000005.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000005",
                    },
                    {
                        "bytes_verified": 10617,
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "files_published": 0,
                        "files_reused": 16,
                        "manifest_sha256": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000006.json"
                        ),
                        "registry_commit": "1111111111111111111111111111111111111111",
                        "run_id": "b0000000000000000000000000000006",
                    },
                    {
                        "bytes_verified": 5524,
                        "dataset_id": "eurostat-services-energy-time",
                        "files_published": 0,
                        "files_reused": 3,
                        "manifest_sha256": (
                            "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000007.json"
                        ),
                        "registry_commit": "2222222222222222222222222222222222222222",
                        "run_id": "b0000000000000000000000000000007",
                    },
                    {
                        "bytes_verified": 4626,
                        "dataset_id": "eurostat-services-relative-prices",
                        "files_published": 0,
                        "files_reused": 2,
                        "manifest_sha256": (
                            "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                        ),
                        "receipt_path": (
                            "<scratch>/receipts/registry_handoff_ingestion_b00000000000000000"
                            "00000000000008.json"
                        ),
                        "registry_commit": "3333333333333333333333333333333333333333",
                        "run_id": "b0000000000000000000000000000008",
                    },
                ],
                "operation": "gdp_resilience_ingestion",
            },
        },
        "replay_receipt": {
            "bytes_verified": 4626,
            "citation": "Example publisher, eurostat-services-relative-prices (2026)",
            "created_at": "2026-12-07T12:00:01.250000+00:00",
            "dataset_id": "eurostat-services-relative-prices",
            "duration_seconds": 1.25,
            "fetch_statistics": {
                "attempts": 0,
                "cached_bytes": 4626,
                "cached_objects": 2,
                "downloaded_bytes": 0,
                "retries": 0,
            },
            "files_published": 0,
            "files_reused": 2,
            "license_name": "CC-BY-4.0",
            "license_url": "https://creativecommons.org/licenses/by/4.0/",
            "lifecycle_status": "active",
            "manifest_sha256": "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b",
            "manifest_version": 1,
            "objects": [
                {
                    "destination_uri": (
                        "file:///<scratch>/store/canonical/eurostat-services-relative-pri"
                        "ces/3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ff"
                        "a7f0/raw/nama_10_a64.json"
                    ),
                    "format": "json",
                    "role": "raw",
                    "sha256": "3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ffa7f0",
                    "size_bytes": 2649,
                    "source_path": (
                        "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json"
                    ),
                    "source_transport": "verified_store",
                    "source_uri": (
                        "https://raw.githubusercontent.com/DiogoRibeiro7/data/33333333333"
                        "33333333333333333333333333333/datasets/eurostat-services-relativ"
                        "e-prices/raw/nama_10_a64.json"
                    ),
                    "status": "reused",
                    "storage_key": (
                        "canonical/eurostat-services-relative-prices/3669c30324fbfd34ec47"
                        "632c6124de6848c804e8d9e08651028a7d7836ffa7f0/raw/nama_10_a64.json"
                    ),
                },
                {
                    "destination_uri": (
                        "file:///<scratch>/store/canonical/eurostat-services-relative-pri"
                        "ces/302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f48977"
                        "8a4b/raw/nama_10_a64_e.json"
                    ),
                    "format": "json",
                    "role": "raw",
                    "sha256": "302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b",
                    "size_bytes": 1977,
                    "source_path": (
                        "datasets/eurostat-services-relative-prices/raw/nama_10_a64_e.json"
                    ),
                    "source_transport": "verified_store",
                    "source_uri": (
                        "https://raw.githubusercontent.com/DiogoRibeiro7/data/33333333333"
                        "33333333333333333333333333333/datasets/eurostat-services-relativ"
                        "e-prices/raw/nama_10_a64_e.json"
                    ),
                    "status": "reused",
                    "storage_key": (
                        "canonical/eurostat-services-relative-prices/302b4a0e851f2a5a442d"
                        "0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b/raw/nama_10_a64_e.json"
                    ),
                },
            ],
            "pipeline_name": "registry_handoff_ingestion",
            "plan_locally_verified": True,
            "registry": {
                "commit": "3333333333333333333333333333333333333333",
                "repository": "DiogoRibeiro7/data",
            },
            "run_id": "b0000000000000000000000000000008",
            "source": {
                "publisher": "Example publisher",
                "retrieved_at": "2026-11-26",
                "snapshot": "2026-11-26",
                "url": "https://example.org/eurostat-services-relative-prices",
            },
            "source_transport": "https_or_verified_store",
            "started_at": "2026-12-07T12:00:00+00:00",
            "status": "success",
            "title": "Example snapshot eurostat-services-relative-prices",
        },
        "requests": {
            "count": 39,
            "first": [
                (
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/11111111111"
                    "11111111111111111111111111111/datasets/world-bank-wdi-gdp-resili"
                    "ence-2026-11-26/raw/NV.AGR.TOTL.ZS.metadata.json"
                ),
                "GET",
                [
                    [
                        "Accept-encoding",
                        "identity",
                    ],
                    [
                        "User-agent",
                        "data-platform-lab/registry-fetch",
                    ],
                ],
                30,
            ],
            "sha256": "a456101cdd9b17912da6ef2e4ae2fc8ec9fef53917ef227c55d73a7fb174ac1d",
        },
        "stored": {
            "objects": 39,
            "sha256": "bddc59361d2573abfc8bbc41f29140ff86e233cf8f5811a6434c4dce8737f4c7",
        },
        "stores": [
            [
                "LocalBlobStore",
                "<scratch>/store",
            ],
            "HandoffError: S3 apply requires an explicit bucket and endpoint.",
        ],
    },
    "bronze_refusals": {
        "commands": [
            {
                "status": 2,
                "stderr": "",
                "stdout": {
                    "error": {
                        "code": "invalid_batch",
                        "message": "[Errno 2] No such file or directory: '<scratch>/missing.json'",
                    },
                },
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR [--root ROOT] [--receipt-dir RECEIPT_DIR] "
                    "[--backend {local,s3}] [--bucket BUCKET] [--endpoint-url "
                    "ENDPOINT_URL] [--region REGION] [--key-prefix KEY_PREFIX] "
                    "[--apply] example-command: error: the following arguments are "
                    "required: --handoff-dir"
                ),
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR [--root ROOT] [--receipt-dir RECEIPT_DIR] "
                    "[--backend {local,s3}] [--bucket BUCKET] [--endpoint-url "
                    "ENDPOINT_URL] [--region REGION] [--key-prefix KEY_PREFIX] "
                    "[--apply] example-command: error: argument --backend: invalid "
                    "choice: 'gcs' (choose from local, s3)"
                ),
                "stdout": "",
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR [--root ROOT] [--receipt-dir RECEIPT_DIR] "
                    "[--backend {local,s3}] [--bucket BUCKET] [--endpoint-url "
                    "ENDPOINT_URL] [--region REGION] [--key-prefix KEY_PREFIX] "
                    "[--apply] example-command: error: unrecognized arguments: --appl"
                ),
                "stdout": "",
            },
        ],
        "execute": "HandoffError: handoff differs from the planned manifest SHA-256",
        "handoffs": [
            "HandoffError: Require handoffs generated with local and Git checkout verification.",
            "HandoffError: Require handoffs generated with local and Git checkout verification.",
            "HandoffError: Object inventory mismatch for eurostat-services-energy-time.",
            "HandoffError: Object inventory mismatch for eurostat-services-energy-time.",
            "HandoffError: Object inventory mismatch for eurostat-services-energy-time.",
            "HandoffError: objects[0]: source_uri does not match the pinned source",
            (
                "FileNotFoundError: [Errno 2] No such file or directory: "
                "'<scratch>/refusal-handoffs-6/eurostat-services-energy-time.json'"
            ),
        ],
        "sources": [
            "HandoffError: Unsupported source inventory.",
            "HandoffError: Unsupported source inventory.",
            "HandoffError: Source inventory must declare datasets.",
            "HandoffError: Invalid source inventory entry.",
            "HandoffError: Invalid or duplicate pinned dataset identity.",
            "HandoffError: Invalid or duplicate pinned dataset identity.",
            "HandoffError: Invalid or duplicate pinned dataset identity.",
            "HandoffError: Invalid pinned object inventory.",
            "HandoffError: Invalid pinned object inventory.",
            "HandoffError: Invalid object pin.",
            "HandoffError: Invalid or duplicate object pin.",
            "HandoffError: Invalid or duplicate object pin.",
            "HandoffError: Invalid or duplicate object pin.",
            "HandoffError: Invalid or duplicate object pin.",
            "HandoffError: Invalid or duplicate object pin.",
            "HandoffError: Invalid or duplicate object pin.",
            "HandoffError: Pinned inventory exceeds the transfer budget.",
            "HandoffError: Source inventory or handoff must be a JSON object.",
            "HandoffError: Source inventory or handoff exceeds the 1 MiB limit.",
            "JSONDecodeError: Expecting value: line 1 column 1 (char 0)",
        ],
    },
    "constants": {
        "bronze": [
            "DiogoRibeiro7/data",
            1048576,
            16777216,
            67108864,
        ],
        "decode": [
            "world-bank-wdi-gdp-resilience-2026-11-26",
            "world-bank-cwon-2024-gdp-resilience-2026-11-26",
            "eurostat-services-energy-time",
            "eurostat-services-relative-prices",
            {
                "eurostat-services-energy-time": [
                    "nama_10_a10",
                    "nama_10_a10_e",
                ],
                "eurostat-services-relative-prices": [
                    "nama_10_a64",
                    "nama_10_a64_e",
                ],
            },
            {
                "NV.AGR.TOTL.ZS": "percent_gdp",
                "NV.IND.MANF.ZS": "percent_gdp",
                "NV.IND.TOTL.ZS": "percent_gdp",
                "NV.SRV.TOTL.ZS": "percent_gdp",
                "NY.GDP.MKTP.CD": "current_usd",
                "NY.GDP.MKTP.KD": "constant_2015_usd",
                "NY.GDP.MKTP.PP.CD": "current_international_dollar_ppp",
                "SP.POP.TOTL": "persons",
            },
            {
                "NW.HCA.PC": "real_chained_2019_usd_per_capita",
                "NW.NCA.SSOI.PC": "real_chained_2019_usd_per_capita",
                "NW.NCA.TOTL.PC": "real_chained_2019_usd_per_capita",
                "NW.NFA.PC": "real_chained_2019_usd_per_capita",
                "NW.NFL.PC": "real_chained_2019_usd_per_capita",
                "NW.PCA.PC": "real_chained_2019_usd_per_capita",
                "NW.TOW.PC": "real_chained_2019_usd_per_capita",
            },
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
            ],
            [
                "freq",
                "unit",
                "na_item",
                "nace_r2",
                "geo",
                "time",
            ],
            1000000,
        ],
        "gold": [
            1,
            1,
            "[0-9a-f]{64}",
            {
                "cwon_observations": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "nama_10_a10": "eurostat-services-energy-time",
                "nama_10_a10_e": "eurostat-services-energy-time",
                "nama_10_a64": "eurostat-services-relative-prices",
                "nama_10_a64_e": "eurostat-services-relative-prices",
                "wdi_observations": "world-bank-wdi-gdp-resilience-2026-11-26",
            },
            {
                "country_economy_year": [
                    "gdp_gold_country_economy.sql",
                    "country_iso3, year",
                    1023,
                ],
                "country_wealth_year": [
                    "gdp_gold_country_wealth.sql",
                    "country_iso3, year",
                    858,
                ],
                "eurostat_concentration_year": [
                    "gdp_gold_eurostat_concentration.sql",
                    "level, geo, year",
                    1736,
                ],
                "eurostat_sector_year": [
                    "gdp_gold_eurostat_sector.sql",
                    "level, geo, sector, year",
                    31248,
                ],
            },
            {
                "cwon_observations": 6006,
                "nama_10_a10": 34224,
                "nama_10_a10_e": 32736,
                "nama_10_a64": 208320,
                "nama_10_a64_e": 41664,
                "wdi_observations": 8184,
            },
        ],
        "silver": [
            1,
            "__DPL_SILVER_NULL__",
            [
                [
                    "dataset_id",
                    "VARCHAR",
                ],
                [
                    "registry_commit",
                    "VARCHAR",
                ],
                [
                    "source_id",
                    "VARCHAR",
                ],
                [
                    "indicator",
                    "VARCHAR",
                ],
                [
                    "indicator_name",
                    "VARCHAR",
                ],
                [
                    "country_iso3",
                    "VARCHAR",
                ],
                [
                    "year",
                    "INTEGER",
                ],
                [
                    "unit_code",
                    "VARCHAR",
                ],
                [
                    "source_unit",
                    "VARCHAR",
                ],
                [
                    "status_flag",
                    "VARCHAR",
                ],
                [
                    "source_decimals",
                    "INTEGER",
                ],
                [
                    "presence",
                    "VARCHAR",
                ],
                [
                    "value",
                    "DOUBLE",
                ],
                [
                    "source_path",
                    "VARCHAR",
                ],
                [
                    "source_sha256",
                    "VARCHAR",
                ],
                [
                    "source_position",
                    "BIGINT",
                ],
            ],
            [
                [
                    "dataset_id",
                    "VARCHAR",
                ],
                [
                    "registry_commit",
                    "VARCHAR",
                ],
                [
                    "source_table",
                    "VARCHAR",
                ],
                [
                    "frequency",
                    "VARCHAR",
                ],
                [
                    "unit_code",
                    "VARCHAR",
                ],
                [
                    "na_item",
                    "VARCHAR",
                ],
                [
                    "nace_r2",
                    "VARCHAR",
                ],
                [
                    "geo",
                    "VARCHAR",
                ],
                [
                    "year",
                    "INTEGER",
                ],
                [
                    "presence",
                    "VARCHAR",
                ],
                [
                    "value",
                    "DOUBLE",
                ],
                [
                    "status_flag",
                    "VARCHAR",
                ],
                [
                    "source_path",
                    "VARCHAR",
                ],
                [
                    "source_sha256",
                    "VARCHAR",
                ],
                [
                    "source_position",
                    "BIGINT",
                ],
            ],
            "indicator, country_iso3, year",
            "frequency, unit_code, na_item, nace_r2, geo, year",
        ],
    },
    "decode": {
        "example": [
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CP_MEUR",
                "B1G",
                "C",
                "PT",
                2000,
                "observed",
                0.0,
                None,
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                0,
            ],
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CP_MEUR",
                "B1G",
                "C",
                "PT",
                2001,
                "explicit_null",
                None,
                "u",
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                1,
            ],
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CLV20_MEUR",
                "B1G",
                "C",
                "PT",
                2000,
                "observed",
                1.25,
                None,
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                2,
            ],
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CLV20_MEUR",
                "B1G",
                "C",
                "PT",
                2001,
                "absent",
                None,
                "p",
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                3,
            ],
        ],
        "nama_10_a10": {
            "first": [
                "eurostat-services-energy-time",
                "2222222222222222222222222222222222222222",
                "nama_10_a10",
                "A",
                "CP_MEUR",
                "B1G",
                "TOTAL",
                "EU27_2020",
                2023,
                "observed",
                5000.0,
                None,
                "datasets/eurostat-services-energy-time/raw/nama_10_a10.json",
                "11dba8a14d5947c6fb5b4dd6469e174659cc3572e4f04e37233d5cc2cfa31e5f",
                0,
            ],
            "first_observed": [
                "eurostat-services-energy-time",
                "2222222222222222222222222222222222222222",
                "nama_10_a10",
                "A",
                "CP_MEUR",
                "B1G",
                "TOTAL",
                "EU27_2020",
                2023,
                "observed",
                5000.0,
                None,
                "datasets/eurostat-services-energy-time/raw/nama_10_a10.json",
                "11dba8a14d5947c6fb5b4dd6469e174659cc3572e4f04e37233d5cc2cfa31e5f",
                0,
            ],
            "last": [
                "eurostat-services-energy-time",
                "2222222222222222222222222222222222222222",
                "nama_10_a10",
                "A",
                "CLV20_MEUR",
                "B1G",
                "R-U",
                "NO",
                2025,
                "absent",
                None,
                None,
                "datasets/eurostat-services-energy-time/raw/nama_10_a10.json",
                "11dba8a14d5947c6fb5b4dd6469e174659cc3572e4f04e37233d5cc2cfa31e5f",
                215,
            ],
            "presence": {
                "absent": 78,
                "explicit_null": 1,
                "observed": 137,
            },
            "rows": 216,
            "sha256": "8759fd29894e1aaf4c2f75c87a687e9349ee95e532023e5024b7ae02550369a6",
        },
        "nama_10_a10_e": {
            "first": [
                "eurostat-services-energy-time",
                "2222222222222222222222222222222222222222",
                "nama_10_a10_e",
                "A",
                "THS_HW",
                "EMP_DC",
                "TOTAL",
                "PT",
                2023,
                "observed",
                4000.0,
                None,
                "datasets/eurostat-services-energy-time/raw/nama_10_a10_e.json",
                "2184fb328f1960285e1d33e691be8745a982caf869cac9b73b30e945dc28baac",
                0,
            ],
            "first_observed": [
                "eurostat-services-energy-time",
                "2222222222222222222222222222222222222222",
                "nama_10_a10_e",
                "A",
                "THS_HW",
                "EMP_DC",
                "TOTAL",
                "PT",
                2023,
                "observed",
                4000.0,
                None,
                "datasets/eurostat-services-energy-time/raw/nama_10_a10_e.json",
                "2184fb328f1960285e1d33e691be8745a982caf869cac9b73b30e945dc28baac",
                0,
            ],
            "last": [
                "eurostat-services-energy-time",
                "2222222222222222222222222222222222222222",
                "nama_10_a10_e",
                "A",
                "THS_HW",
                "EMP_DC",
                "R-U",
                "EU27_2020",
                2024,
                "observed",
                14280.0,
                None,
                "datasets/eurostat-services-energy-time/raw/nama_10_a10_e.json",
                "2184fb328f1960285e1d33e691be8745a982caf869cac9b73b30e945dc28baac",
                47,
            ],
            "presence": {
                "absent": 2,
                "observed": 46,
            },
            "rows": 48,
            "sha256": "45d79199c0b8e89a3c9ff46310c7dd381ce00e63455a38052143bcafb73f84c8",
        },
        "nama_10_a64": {
            "first": [
                "eurostat-services-relative-prices",
                "3333333333333333333333333333333333333333",
                "nama_10_a64",
                "A",
                "CP_MEUR",
                "B1G",
                "TOTAL",
                "EU27_2020",
                2024,
                "observed",
                5000.0,
                None,
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json",
                "3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ffa7f0",
                0,
            ],
            "first_observed": [
                "eurostat-services-relative-prices",
                "3333333333333333333333333333333333333333",
                "nama_10_a64",
                "A",
                "CP_MEUR",
                "B1G",
                "TOTAL",
                "EU27_2020",
                2024,
                "observed",
                5000.0,
                None,
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json",
                "3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ffa7f0",
                0,
            ],
            "last": [
                "eurostat-services-relative-prices",
                "3333333333333333333333333333333333333333",
                "nama_10_a64",
                "A",
                "CLV20_MEUR",
                "B1G",
                "U",
                "PT",
                2025,
                "explicit_null",
                None,
                None,
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json",
                "3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ffa7f0",
                199,
            ],
            "presence": {
                "explicit_null": 50,
                "observed": 150,
            },
            "rows": 200,
            "sha256": "58be42b9170f5cbb22625af0e9d4790556b1c678ab2db6ecfa4fe8c86ded4a5b",
        },
        "nama_10_a64_e": {
            "first": [
                "eurostat-services-relative-prices",
                "3333333333333333333333333333333333333333",
                "nama_10_a64_e",
                "A",
                "THS_HW",
                "EMP_DC",
                "TOTAL",
                "PT",
                2024,
                "observed",
                3000.0,
                None,
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64_e.json",
                "302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b",
                0,
            ],
            "first_observed": [
                "eurostat-services-relative-prices",
                "3333333333333333333333333333333333333333",
                "nama_10_a64_e",
                "A",
                "THS_HW",
                "EMP_DC",
                "TOTAL",
                "PT",
                2024,
                "observed",
                3000.0,
                None,
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64_e.json",
                "302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b",
                0,
            ],
            "last": [
                "eurostat-services-relative-prices",
                "3333333333333333333333333333333333333333",
                "nama_10_a64_e",
                "A",
                "THS_HW",
                "EMP_DC",
                "U",
                "PT",
                2025,
                "absent",
                None,
                None,
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64_e.json",
                "302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b",
                49,
            ],
            "presence": {
                "absent": 4,
                "observed": 46,
            },
            "rows": 50,
            "sha256": "78cdc1d67207b03742b9b50a5e5575c3a856ab4d7529970b451fd24f0112bd40",
        },
        "world-bank-cwon-2024-gdp-resilience-2026-11-26": {
            "first": [
                "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "1111111111111111111111111111111111111111",
                "59",
                "NW.HCA.PC",
                "Human capital per capita",
                "AUT",
                1995,
                "real_chained_2019_usd_per_capita",
                None,
                None,
                None,
                "absent",
                None,
                (
                    "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/raw/acqu"
                    "isition-manifest.json"
                ),
                "ccd73d74027621a4ef65ddf4df4bcfa5d6d49405d90f4ff5ea47fc2c40873524",
                None,
            ],
            "first_observed": [
                "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "1111111111111111111111111111111111111111",
                "59",
                "NW.HCA.PC",
                "Human capital per capita",
                "BGR",
                1995,
                "real_chained_2019_usd_per_capita",
                "",
                "",
                1,
                "observed",
                7812.5,
                (
                    "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/raw/NW.H"
                    "CA.PC.page-1.json"
                ),
                "883bc4a86ad8e72b6fd05c4c84a92a2af3d86d4d2b66f6668244e6a67955f244",
                0,
            ],
            "last": [
                "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "1111111111111111111111111111111111111111",
                "59",
                "NW.TOW.PC",
                "Total wealth per capita",
                "USA",
                2020,
                "real_chained_2019_usd_per_capita",
                None,
                None,
                None,
                "absent",
                None,
                (
                    "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/raw/acqu"
                    "isition-manifest.json"
                ),
                "ccd73d74027621a4ef65ddf4df4bcfa5d6d49405d90f4ff5ea47fc2c40873524",
                None,
            ],
            "presence": {
                "absent": 5971,
                "explicit_null": 7,
                "observed": 28,
            },
            "rows": 6006,
            "sha256": "958bdf16cdac9e5b77ee867b4abf8216e7bdc4fd2094d8117d2d17464fb38f2d",
        },
        "world-bank-wdi-gdp-resilience-2026-11-26": {
            "first": [
                "world-bank-wdi-gdp-resilience-2026-11-26",
                "1111111111111111111111111111111111111111",
                "2",
                "NV.AGR.TOTL.ZS",
                "Agriculture, value added (% of GDP)",
                "AUT",
                1995,
                "percent_gdp",
                None,
                None,
                None,
                "absent",
                None,
                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/acquisition-manifest.json",
                "2f64437ed5bb6067a58234697badffc3d8b870fb569946be86fc0f6541dd9096",
                None,
            ],
            "first_observed": [
                "world-bank-wdi-gdp-resilience-2026-11-26",
                "1111111111111111111111111111111111111111",
                "2",
                "NV.AGR.TOTL.ZS",
                "Agriculture, value added (% of GDP)",
                "PRT",
                2022,
                "percent_gdp",
                "",
                "",
                1,
                "observed",
                7.0,
                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV.AGR.TOTL.ZS.page-1.json",
                "c0ddd72c193c4fd762a836f66370cae5925c0f0b2dcef5cd990e053ba830b2e3",
                0,
            ],
            "last": [
                "world-bank-wdi-gdp-resilience-2026-11-26",
                "1111111111111111111111111111111111111111",
                "2",
                "SP.POP.TOTL",
                "Population, total",
                "USA",
                2025,
                "persons",
                None,
                None,
                None,
                "absent",
                None,
                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/acquisition-manifest.json",
                "2f64437ed5bb6067a58234697badffc3d8b870fb569946be86fc0f6541dd9096",
                None,
            ],
            "presence": {
                "absent": 8136,
                "explicit_null": 8,
                "observed": 40,
            },
            "rows": 8184,
            "sha256": "18f9cb70a139e211cf9ab76d2e0ecf06223b2531304af8fcec7ab15c214d3924",
        },
    },
    "decode_refusals": {
        "eurostat": [
            "SilverError: Unsupported Eurostat table.",
            "SilverError: Unsupported Eurostat table.",
            "SilverError: Unexpected JSON-stat dimensions.",
            "SilverError: Unexpected JSON-stat dimensions.",
            "SilverError: Unexpected JSON-stat dimensions.",
            "SilverError: Unexpected JSON-stat dimensions.",
            "SilverError: JSON-stat cube exceeds the model's cell limit.",
            "SilverError: Invalid JSON-stat category position.",
            "SilverError: Incomplete JSON-stat category positions.",
            "SilverError: JSON-stat category size or uniqueness mismatch.",
            "SilverError: Unsupported JSON-stat category index.",
            "SilverError: Invalid JSON-stat category position.",
            "SilverError: JSON-stat dense array size differs from dimensions.",
            "SilverError: Expected a JSON-stat sparse object or dense array.",
            "SilverError: Invalid JSON-stat cell position.",
            "SilverError: Duplicate or out-of-range JSON-stat cell.",
            "SilverError: Observation must be finite numeric or null.",
            "SilverError: Invalid text: status",
            "SilverError: Unexpected national-accounts frequency or year.",
            "SilverError: Unexpected national-accounts frequency or year.",
            "SilverError: Invalid integer: time",
        ],
        "world_bank": [
            "SilverError: Unsupported World Bank snapshot.",
            "SilverError: World Bank acquisition manifest scope differs from the model.",
            "SilverError: World Bank acquisition manifest scope differs from the model.",
            "SilverError: World Bank acquisition manifest scope differs from the model.",
            "SilverError: World Bank acquisition manifest scope differs from the model.",
            "KeyError: 'raw/acquisition-manifest.json'",
            "SilverError: Unexpected World Bank metadata: NV.AGR.TOTL.ZS",
            "SilverError: Unexpected World Bank metadata: NV.AGR.TOTL.ZS",
            "SilverError: Invalid text: indicator name",
            "SilverError: Missing World Bank pages: NV.AGR.TOTL.ZS",
            "SilverError: Invalid World Bank page: NV.AGR.TOTL.ZS/1",
            "SilverError: Invalid World Bank page: NV.AGR.TOTL.ZS/1",
            "SilverError: Invalid World Bank page: NV.AGR.TOTL.ZS/2",
            "SilverError: Invalid integer: page",
            "SilverError: Invalid or duplicate World Bank observation: ('XKX', 2022)",
            "SilverError: Invalid text: ISO3",
            "SilverError: Invalid or duplicate World Bank observation: ('PRT', 1994)",
            "SilverError: Invalid integer: year",
            "SilverError: Invalid or duplicate World Bank observation: ('PRT', 2022)",
            "SilverError: Observation must be finite numeric or null.",
            "SilverError: Observation must be finite numeric or null.",
            "SilverError: Observation must be finite numeric or null.",
            "SilverError: Invalid text: source unit",
            "SilverError: Invalid integer: decimal",
            "SilverError: Invalid or duplicate World Bank observation: ('PRT', 2022)",
            "SilverError: World Bank coverage differs from the manifest: NV.AGR.TOTL.ZS",
        ],
    },
    "gold": {
        "apply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "operation": "gdp_resilience_gold",
                "outputs": [
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/country_economy_year.parquet"
                        ),
                        "rows": 1023,
                        "sha256": (
                            "d7a25496d19be6a48ba21ea3929183a7bc71a23c316b5a6d1f5885b0e51000f3"
                        ),
                        "status": "published",
                        "table": "country_economy_year",
                    },
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/country_wealth_year.parquet"
                        ),
                        "rows": 858,
                        "sha256": (
                            "7d9f2edd9d36687924b25e81c86eb416b3fc276202255a70cff2c2053a20b195"
                        ),
                        "status": "published",
                        "table": "country_wealth_year",
                    },
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/eurostat_sector_year.parquet"
                        ),
                        "rows": 168,
                        "sha256": (
                            "c76c6176bb8bd91265f84566a9ba669e86fa2d3012608937a9156d4129c9395e"
                        ),
                        "status": "published",
                        "table": "eurostat_sector_year",
                    },
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/eurostat_concentration_year."
                            "parquet"
                        ),
                        "rows": 10,
                        "sha256": (
                            "a288c424b0c05a5319e7953c62fb51d0741b764d34fc7f9111689b3e0b986042"
                        ),
                        "status": "published",
                        "table": "eurostat_concentration_year",
                    },
                ],
                "receipt_path": (
                    "<scratch>/g/manifests/gdp_resilience_gold_d000000000000000000000"
                    "0000000001.json"
                ),
                "vintage_sha256": (
                    "25b3f4c998aeb500ab263d151c57960300a1fcfdbb69f759278cc99fe8b9758c"
                ),
            },
        },
        "prepare": {
            "attribution": [
                {
                    "bronze_receipt_sha256": (
                        "0a7fb9d13c84bbc34314caec5da6da98b95e4ca8cc24a8c4851bd3c1fb872632"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000007",
                    "citation": "Example publisher, eurostat-services-energy-time (2026)",
                    "dataset_id": "eurostat-services-energy-time",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                    ),
                    "objects_verified": 3,
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-energy-time",
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "84ec3141541d885639c830c61b3356f64ce3be835696e78b986d9d775a8912f1"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000008",
                    "citation": "Example publisher, eurostat-services-relative-prices (2026)",
                    "dataset_id": "eurostat-services-relative-prices",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                    ),
                    "objects_verified": 2,
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-relative-prices",
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "85b782c24d3fe02da88007ebc795824ccfdc6871a2cd1020e86505d62c767f09"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000006",
                    "citation": (
                        "Example publisher, world-bank-cwon-2024-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "objects_verified": 16,
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": (
                            "https://example.org/world-bank-cwon-2024-gdp-resilience-2026-11-26"
                        ),
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "77f13851ffa666da9b6a3672a98c53ef7c76d206199d0398005b59673249ee9f"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000005",
                    "citation": (
                        "Example publisher, world-bank-wdi-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                    ),
                    "objects_verified": 18,
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/world-bank-wdi-gdp-resilience-2026-11-26",
                    },
                },
            ],
            "inputs": [
                [
                    "cwon_observations",
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "1111111111111111111111111111111111111111",
                    "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40",
                    "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944",
                    6006,
                    (
                        "<scratch>/c/silver/gdp-resilience/v1/world-bank-cwon-2024-gdp-re"
                        "silience-2026-11-26/1111111111111111111111111111111111111111/300"
                        "7c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40/cw"
                        "on_observations.parquet"
                    ),
                    "cbef59f537997eea48b1fcc3ee26b72c585cfe81d6842ede104d1f1d988d86ed",
                ],
                [
                    "nama_10_a10",
                    "eurostat-services-energy-time",
                    "2222222222222222222222222222222222222222",
                    "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221",
                    "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc",
                    216,
                    (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                        "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                        "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10.parquet"
                    ),
                    "1aef9d33feec0b4b378b17e3977cbfbcef0f8a55655201e58f8369b040ffe7af",
                ],
                [
                    "nama_10_a10_e",
                    "eurostat-services-energy-time",
                    "2222222222222222222222222222222222222222",
                    "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221",
                    "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6",
                    48,
                    (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                        "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                        "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10_e.parquet"
                    ),
                    "1aef9d33feec0b4b378b17e3977cbfbcef0f8a55655201e58f8369b040ffe7af",
                ],
                [
                    "nama_10_a64",
                    "eurostat-services-relative-prices",
                    "3333333333333333333333333333333333333333",
                    "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b",
                    "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e",
                    200,
                    (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                        "prices/3333333333333333333333333333333333333333/cea2074831138617"
                        "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64.parquet"
                    ),
                    "cdc839980889f52790fac535c2420c242e8292502de58530faa2adbaa53a6cdc",
                ],
                [
                    "nama_10_a64_e",
                    "eurostat-services-relative-prices",
                    "3333333333333333333333333333333333333333",
                    "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b",
                    "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7",
                    50,
                    (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                        "prices/3333333333333333333333333333333333333333/cea2074831138617"
                        "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64_e.parquet"
                    ),
                    "cdc839980889f52790fac535c2420c242e8292502de58530faa2adbaa53a6cdc",
                ],
                [
                    "wdi_observations",
                    "world-bank-wdi-gdp-resilience-2026-11-26",
                    "1111111111111111111111111111111111111111",
                    "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6",
                    "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8",
                    8184,
                    (
                        "<scratch>/c/silver/gdp-resilience/v1/world-bank-wdi-gdp-resilien"
                        "ce-2026-11-26/1111111111111111111111111111111111111111/fc4e277a3"
                        "fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6/wdi_obse"
                        "rvations.parquet"
                    ),
                    "0be9a1e9cf9493d6be5d70d594a5a017e6c15b5c73221d8f2bba1743713184d6",
                ],
            ],
            "receipt_sha256": "915111c12b43be45e0a3eb59f318de6b8d715d6b2734b3593dfe4a8564e6947a",
            "silver_run_id": "c0000000000000000000000000000002",
            "vintage_sha256": "25b3f4c998aeb500ab263d151c57960300a1fcfdbb69f759278cc99fe8b9758c",
        },
        "preview": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "inputs": [
                    {
                        "rows": 6006,
                        "sha256": (
                            "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944"
                        ),
                        "table": "cwon_observations",
                    },
                    {
                        "rows": 216,
                        "sha256": (
                            "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc"
                        ),
                        "table": "nama_10_a10",
                    },
                    {
                        "rows": 48,
                        "sha256": (
                            "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6"
                        ),
                        "table": "nama_10_a10_e",
                    },
                    {
                        "rows": 200,
                        "sha256": (
                            "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e"
                        ),
                        "table": "nama_10_a64",
                    },
                    {
                        "rows": 50,
                        "sha256": (
                            "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7"
                        ),
                        "table": "nama_10_a64_e",
                    },
                    {
                        "rows": 8184,
                        "sha256": (
                            "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8"
                        ),
                        "table": "wdi_observations",
                    },
                ],
                "operation": "gdp_resilience_gold_plan",
                "planned_tables": {
                    "country_economy_year": 1023,
                    "country_wealth_year": 858,
                    "eurostat_concentration_year": 10,
                    "eurostat_sector_year": 168,
                },
                "silver_run_id": "c0000000000000000000000000000002",
                "vintage_sha256": (
                    "25b3f4c998aeb500ab263d151c57960300a1fcfdbb69f759278cc99fe8b9758c"
                ),
            },
        },
        "preview_wrote": False,
        "receipt": {
            "created_at": "2026-12-07T12:00:00+00:00",
            "inputs": [
                {
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "rows": 6006,
                    "sha256": "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944",
                    "table": "cwon_observations",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "manifest_sha256": (
                        "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                    ),
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "rows": 216,
                    "sha256": "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc",
                    "table": "nama_10_a10",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "manifest_sha256": (
                        "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                    ),
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "rows": 48,
                    "sha256": "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6",
                    "table": "nama_10_a10_e",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "manifest_sha256": (
                        "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                    ),
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "rows": 200,
                    "sha256": "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e",
                    "table": "nama_10_a64",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "manifest_sha256": (
                        "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                    ),
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "rows": 50,
                    "sha256": "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7",
                    "table": "nama_10_a64_e",
                },
                {
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "manifest_sha256": (
                        "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                    ),
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "rows": 8184,
                    "sha256": "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8",
                    "table": "wdi_observations",
                },
            ],
            "model_version": 1,
            "outputs": [
                {
                    "path": (
                        "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                        "60300a1fcfdbb69f759278cc99fe8b9758c/country_economy_year.parquet"
                    ),
                    "rows": 1023,
                    "sha256": "d7a25496d19be6a48ba21ea3929183a7bc71a23c316b5a6d1f5885b0e51000f3",
                    "status": "published",
                    "table": "country_economy_year",
                },
                {
                    "path": (
                        "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                        "60300a1fcfdbb69f759278cc99fe8b9758c/country_wealth_year.parquet"
                    ),
                    "rows": 858,
                    "sha256": "7d9f2edd9d36687924b25e81c86eb416b3fc276202255a70cff2c2053a20b195",
                    "status": "published",
                    "table": "country_wealth_year",
                },
                {
                    "path": (
                        "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                        "60300a1fcfdbb69f759278cc99fe8b9758c/eurostat_sector_year.parquet"
                    ),
                    "rows": 168,
                    "sha256": "c76c6176bb8bd91265f84566a9ba669e86fa2d3012608937a9156d4129c9395e",
                    "status": "published",
                    "table": "eurostat_sector_year",
                },
                {
                    "path": (
                        "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                        "60300a1fcfdbb69f759278cc99fe8b9758c/eurostat_concentration_year."
                        "parquet"
                    ),
                    "rows": 10,
                    "sha256": "a288c424b0c05a5319e7953c62fb51d0741b764d34fc7f9111689b3e0b986042",
                    "status": "published",
                    "table": "eurostat_concentration_year",
                },
            ],
            "pipeline_name": "gdp_resilience_gold",
            "run_id": "d0000000000000000000000000000001",
            "schema_version": 1,
            "silver_model_version": 1,
            "silver_receipt_sha256": (
                "915111c12b43be45e0a3eb59f318de6b8d715d6b2734b3593dfe4a8564e6947a"
            ),
            "silver_run_id": "c0000000000000000000000000000002",
            "source_attribution": [
                {
                    "bronze_receipt_sha256": (
                        "0a7fb9d13c84bbc34314caec5da6da98b95e4ca8cc24a8c4851bd3c1fb872632"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000007",
                    "citation": "Example publisher, eurostat-services-energy-time (2026)",
                    "dataset_id": "eurostat-services-energy-time",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                    ),
                    "objects_verified": 3,
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-energy-time",
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "84ec3141541d885639c830c61b3356f64ce3be835696e78b986d9d775a8912f1"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000008",
                    "citation": "Example publisher, eurostat-services-relative-prices (2026)",
                    "dataset_id": "eurostat-services-relative-prices",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                    ),
                    "objects_verified": 2,
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-relative-prices",
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "85b782c24d3fe02da88007ebc795824ccfdc6871a2cd1020e86505d62c767f09"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000006",
                    "citation": (
                        "Example publisher, world-bank-cwon-2024-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "objects_verified": 16,
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": (
                            "https://example.org/world-bank-cwon-2024-gdp-resilience-2026-11-26"
                        ),
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "77f13851ffa666da9b6a3672a98c53ef7c76d206199d0398005b59673249ee9f"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000005",
                    "citation": (
                        "Example publisher, world-bank-wdi-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                    ),
                    "objects_verified": 18,
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/world-bank-wdi-gdp-resilience-2026-11-26",
                    },
                },
            ],
            "sql_sha256": {
                "country_economy_year": (
                    "fe0053605220ecc998c89f4e58635e29b9362d91bd58dc9430ab9bceaf078a4d"
                ),
                "country_wealth_year": (
                    "6913d52541556f25d9de5929cdbccd964c86d3f46e7f69fc3c9ce36d436ed7a8"
                ),
                "eurostat_concentration_year": (
                    "18a640cefeef439f2bc7a82516a0f304b1e5215add62890c05f87d335399a495"
                ),
                "eurostat_sector_year": (
                    "b027f7e9b8dfaf79a9a1912abdc83fea50db35bb1b66f4c85a731588b858a5d9"
                ),
            },
            "status": "success",
            "vintage_sha256": "25b3f4c998aeb500ab263d151c57960300a1fcfdbb69f759278cc99fe8b9758c",
        },
        "receipts": {
            "gdp_resilience_gold_d0000000000000000000000000000001.json": (
                "5b471caf54395a248a38059e47b2ecfc10b91f062fe28a295a34b2bb3358e381"
            ),
            "gdp_resilience_gold_d0000000000000000000000000000002.json": (
                "45d375627832f488ea3c321139fda5f15dc8d1efae1fc4fbb34adea6428c1497"
            ),
        },
        "replay": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "operation": "gdp_resilience_gold",
                "outputs": [
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/country_economy_year.parquet"
                        ),
                        "rows": 1023,
                        "sha256": (
                            "d7a25496d19be6a48ba21ea3929183a7bc71a23c316b5a6d1f5885b0e51000f3"
                        ),
                        "status": "reused",
                        "table": "country_economy_year",
                    },
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/country_wealth_year.parquet"
                        ),
                        "rows": 858,
                        "sha256": (
                            "7d9f2edd9d36687924b25e81c86eb416b3fc276202255a70cff2c2053a20b195"
                        ),
                        "status": "reused",
                        "table": "country_wealth_year",
                    },
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/eurostat_sector_year.parquet"
                        ),
                        "rows": 168,
                        "sha256": (
                            "c76c6176bb8bd91265f84566a9ba669e86fa2d3012608937a9156d4129c9395e"
                        ),
                        "status": "reused",
                        "table": "eurostat_sector_year",
                    },
                    {
                        "path": (
                            "<scratch>/g/gold/gdp-resilience/v1/25b3f4c998aeb500ab263d151c579"
                            "60300a1fcfdbb69f759278cc99fe8b9758c/eurostat_concentration_year."
                            "parquet"
                        ),
                        "rows": 10,
                        "sha256": (
                            "a288c424b0c05a5319e7953c62fb51d0741b764d34fc7f9111689b3e0b986042"
                        ),
                        "status": "reused",
                        "table": "eurostat_concentration_year",
                    },
                ],
                "receipt_path": (
                    "<scratch>/g/manifests/gdp_resilience_gold_d000000000000000000000"
                    "0000000002.json"
                ),
                "vintage_sha256": (
                    "25b3f4c998aeb500ab263d151c57960300a1fcfdbb69f759278cc99fe8b9758c"
                ),
            },
        },
    },
    "gold_helpers": {
        "digest": [
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "b6aba40a7ba89b259df1c4f3f0830e9eff138c872ab1d64a86fee26911afc133",
        ],
        "fingerprint": [
            "'b6aba40a7ba89b259df1c4f3f0830e9eff138c872ab1d64a86fee26911afc133'",
            "'62bf4dac314280c65bfec2a49872d67974db10af14c8a4b84c70166fb11252b9'",
            "GoldError: Expected a regular immutable artifact.",
            "GoldError: Expected a regular immutable artifact.",
        ],
        "hash": [
            "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'",
            "GoldError: Invalid SHA-256 identity.",
            "GoldError: Invalid SHA-256 identity.",
            "GoldError: Invalid SHA-256 identity.",
            "GoldError: Invalid SHA-256 identity.",
            "GoldError: Invalid SHA-256 identity.",
        ],
        "models": {
            "country_economy_year": [
                3566,
                "fe0053605220ecc998c89f4e58635e29b9362d91bd58dc9430ab9bceaf078a4d",
            ],
            "country_wealth_year": [
                1843,
                "6913d52541556f25d9de5929cdbccd964c86d3f46e7f69fc3c9ce36d436ed7a8",
            ],
            "eurostat_concentration_year": [
                1539,
                "18a640cefeef439f2bc7a82516a0f304b1e5215add62890c05f87d335399a495",
            ],
            "eurostat_sector_year": [
                3473,
                "b027f7e9b8dfaf79a9a1912abdc83fea50db35bb1b66f4c85a731588b858a5d9",
            ],
        },
    },
    "gold_refusals": {
        "commands": [
            {
                "status": 2,
                "stderr": "",
                "stdout": {
                    "error": {
                        "code": "invalid_gold_inputs",
                        "message": "[Errno 2] No such file or directory: '<scratch>/missing.json'",
                    },
                },
            },
            {
                "status": 1,
                "stderr": "",
                "stdout": {
                    "error": {
                        "code": "gold_error",
                        "message": "Silver checksum mismatch: cwon_observations",
                    },
                },
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --silver-receipt SILVER_RECEIPT [--silver-root "
                    "SILVER_ROOT] [--output-root OUTPUT_ROOT] [--apply] "
                    "example-command: error: the following arguments are required: "
                    "--silver-receipt"
                ),
                "stdout": "",
            },
        ],
        "materialize": [
            "GoldError: Silver checksum mismatch: cwon_observations",
            "GoldError: Existing immutable Gold artifact differs.",
            "GoldError: Unexpected Gold coverage: eurostat_sector_year",
        ],
        "prepare": [
            "GoldError: Expected a successful Silver v1 receipt.",
            "GoldError: Expected a successful Silver v1 receipt.",
            "GoldError: Expected a successful Silver v1 receipt.",
            "GoldError: Expected a successful Silver v1 receipt.",
            "GoldError: Invalid Silver run ID.",
            "KeyError: 'inputs'",
            "GoldError: Invalid Silver receipt inventory.",
            "GoldError: Missing or duplicate Silver input/output identities.",
            "GoldError: Silver receipt differs from independent source pins.",
            "GoldError: Silver receipt differs from independent source pins.",
            "GoldError: Invalid SHA-256 identity.",
            "GoldError: Invalid Silver table identity or coverage.",
            "GoldError: Invalid Silver table identity or coverage.",
            "GoldError: Invalid Silver table identity or coverage.",
            "GoldError: Invalid SHA-256 identity.",
        ],
    },
    "parquet": {
        "parquet_sha256": "aee88a8299b91079ca423fbcfc5383a21f49cfb1467b397c33ca0dc87fc33f11",
        "read": [
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CP_MEUR",
                "B1G",
                "C",
                "PT",
                2000,
                "observed",
                0.0,
                None,
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                0,
            ],
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CP_MEUR",
                "B1G",
                "C",
                "PT",
                2001,
                "explicit_null",
                None,
                "u",
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                1,
            ],
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CLV20_MEUR",
                "B1G",
                "C",
                "PT",
                2000,
                "observed",
                1.25,
                None,
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                2,
            ],
            [
                "eurostat-services-energy-time",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "nama_10_a10",
                "A",
                "CLV20_MEUR",
                "B1G",
                "C",
                "PT",
                2001,
                "absent",
                None,
                "p",
                "raw/nama_10_a10.json",
                "277077f966fd392693f054c0ecdbc8e00333d8a3bdcb6d2a5e903a683f82667e",
                3,
            ],
        ],
        "refusals": [
            "SilverError: Duplicate Silver observation grain.",
            "SilverError: Invalid Silver row shape or reserved null marker.",
            "SilverError: Invalid Silver row shape or reserved null marker.",
            "SilverError: Empty Silver output.",
        ],
        "rows": 4,
        "staged_csv_sha256": "c39cb576c139b6f341f8e84e7813faae22e73830bfcd16e032a6ac700abc3586",
    },
    "silver": {
        "apply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "operation": "gdp_resilience_silver",
                "outputs": [
                    {
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/world-bank-wdi-gdp-resilien"
                            "ce-2026-11-26/1111111111111111111111111111111111111111/fc4e277a3"
                            "fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6/wdi_obse"
                            "rvations.parquet"
                        ),
                        "rows": 8184,
                        "sha256": (
                            "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8"
                        ),
                        "status": "published",
                        "table": "wdi_observations",
                    },
                    {
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/world-bank-cwon-2024-gdp-re"
                            "silience-2026-11-26/1111111111111111111111111111111111111111/300"
                            "7c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40/cw"
                            "on_observations.parquet"
                        ),
                        "rows": 6006,
                        "sha256": (
                            "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944"
                        ),
                        "status": "published",
                        "table": "cwon_observations",
                    },
                    {
                        "dataset_id": "eurostat-services-energy-time",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                            "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                            "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10.parquet"
                        ),
                        "rows": 216,
                        "sha256": (
                            "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc"
                        ),
                        "status": "published",
                        "table": "nama_10_a10",
                    },
                    {
                        "dataset_id": "eurostat-services-energy-time",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                            "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                            "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10_e.parquet"
                        ),
                        "rows": 48,
                        "sha256": (
                            "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6"
                        ),
                        "status": "published",
                        "table": "nama_10_a10_e",
                    },
                    {
                        "dataset_id": "eurostat-services-relative-prices",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                            "prices/3333333333333333333333333333333333333333/cea2074831138617"
                            "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64.parquet"
                        ),
                        "rows": 200,
                        "sha256": (
                            "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e"
                        ),
                        "status": "published",
                        "table": "nama_10_a64",
                    },
                    {
                        "dataset_id": "eurostat-services-relative-prices",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                            "prices/3333333333333333333333333333333333333333/cea2074831138617"
                            "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64_e.parquet"
                        ),
                        "rows": 50,
                        "sha256": (
                            "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7"
                        ),
                        "status": "published",
                        "table": "nama_10_a64_e",
                    },
                ],
                "receipt_path": (
                    "<scratch>/c/manifests/gdp_resilience_silver_c0000000000000000000"
                    "000000000001.json"
                ),
            },
        },
        "prepare": [
            {
                "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                "manifest_sha256": (
                    "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                ),
                "objects": 18,
                "receipt_sha256": (
                    "77f13851ffa666da9b6a3672a98c53ef7c76d206199d0398005b59673249ee9f"
                ),
                "registry_commit": "1111111111111111111111111111111111111111",
                "run_id": "b0000000000000000000000000000005",
            },
            {
                "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "manifest_sha256": (
                    "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                ),
                "objects": 16,
                "receipt_sha256": (
                    "85b782c24d3fe02da88007ebc795824ccfdc6871a2cd1020e86505d62c767f09"
                ),
                "registry_commit": "1111111111111111111111111111111111111111",
                "run_id": "b0000000000000000000000000000006",
            },
            {
                "dataset_id": "eurostat-services-energy-time",
                "manifest_sha256": (
                    "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                ),
                "objects": 3,
                "receipt_sha256": (
                    "0a7fb9d13c84bbc34314caec5da6da98b95e4ca8cc24a8c4851bd3c1fb872632"
                ),
                "registry_commit": "2222222222222222222222222222222222222222",
                "run_id": "b0000000000000000000000000000007",
            },
            {
                "dataset_id": "eurostat-services-relative-prices",
                "manifest_sha256": (
                    "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                ),
                "objects": 2,
                "receipt_sha256": (
                    "84ec3141541d885639c830c61b3356f64ce3be835696e78b986d9d775a8912f1"
                ),
                "registry_commit": "3333333333333333333333333333333333333333",
                "run_id": "b0000000000000000000000000000008",
            },
        ],
        "preview": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "backend": "local",
                "datasets": [
                    {
                        "bronze_run_id": "b0000000000000000000000000000005",
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "manifest_sha256": (
                            "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                        ),
                        "objects": 18,
                        "registry_commit": "1111111111111111111111111111111111111111",
                    },
                    {
                        "bronze_run_id": "b0000000000000000000000000000006",
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "manifest_sha256": (
                            "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                        ),
                        "objects": 16,
                        "registry_commit": "1111111111111111111111111111111111111111",
                    },
                    {
                        "bronze_run_id": "b0000000000000000000000000000007",
                        "dataset_id": "eurostat-services-energy-time",
                        "manifest_sha256": (
                            "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                        ),
                        "objects": 3,
                        "registry_commit": "2222222222222222222222222222222222222222",
                    },
                    {
                        "bronze_run_id": "b0000000000000000000000000000008",
                        "dataset_id": "eurostat-services-relative-prices",
                        "manifest_sha256": (
                            "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                        ),
                        "objects": 2,
                        "registry_commit": "3333333333333333333333333333333333333333",
                    },
                ],
                "operation": "gdp_resilience_silver_plan",
            },
        },
        "preview_wrote": False,
        "receipt": {
            "created_at": "2026-12-07T12:00:01.250000+00:00",
            "inputs": [
                {
                    "bronze_receipt_sha256": (
                        "77f13851ffa666da9b6a3672a98c53ef7c76d206199d0398005b59673249ee9f"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000005",
                    "citation": (
                        "Example publisher, world-bank-wdi-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                    ),
                    "objects_verified": 18,
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/world-bank-wdi-gdp-resilience-2026-11-26",
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "85b782c24d3fe02da88007ebc795824ccfdc6871a2cd1020e86505d62c767f09"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000006",
                    "citation": (
                        "Example publisher, world-bank-cwon-2024-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "objects_verified": 16,
                    "registry_commit": "1111111111111111111111111111111111111111",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": (
                            "https://example.org/world-bank-cwon-2024-gdp-resilience-2026-11-26"
                        ),
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "0a7fb9d13c84bbc34314caec5da6da98b95e4ca8cc24a8c4851bd3c1fb872632"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000007",
                    "citation": "Example publisher, eurostat-services-energy-time (2026)",
                    "dataset_id": "eurostat-services-energy-time",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                    ),
                    "objects_verified": 3,
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-energy-time",
                    },
                },
                {
                    "bronze_receipt_sha256": (
                        "84ec3141541d885639c830c61b3356f64ce3be835696e78b986d9d775a8912f1"
                    ),
                    "bronze_run_id": "b0000000000000000000000000000008",
                    "citation": "Example publisher, eurostat-services-relative-prices (2026)",
                    "dataset_id": "eurostat-services-relative-prices",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                    ),
                    "objects_verified": 2,
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-relative-prices",
                    },
                },
            ],
            "model_version": 1,
            "outputs": [
                {
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "path": (
                        "<scratch>/c/silver/gdp-resilience/v1/world-bank-wdi-gdp-resilien"
                        "ce-2026-11-26/1111111111111111111111111111111111111111/fc4e277a3"
                        "fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6/wdi_obse"
                        "rvations.parquet"
                    ),
                    "rows": 8184,
                    "sha256": "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8",
                    "status": "reused",
                    "table": "wdi_observations",
                },
                {
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "path": (
                        "<scratch>/c/silver/gdp-resilience/v1/world-bank-cwon-2024-gdp-re"
                        "silience-2026-11-26/1111111111111111111111111111111111111111/300"
                        "7c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40/cw"
                        "on_observations.parquet"
                    ),
                    "rows": 6006,
                    "sha256": "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944",
                    "status": "reused",
                    "table": "cwon_observations",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "path": (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                        "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                        "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10.parquet"
                    ),
                    "rows": 216,
                    "sha256": "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc",
                    "status": "reused",
                    "table": "nama_10_a10",
                },
                {
                    "dataset_id": "eurostat-services-energy-time",
                    "path": (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                        "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                        "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10_e.parquet"
                    ),
                    "rows": 48,
                    "sha256": "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6",
                    "status": "reused",
                    "table": "nama_10_a10_e",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "path": (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                        "prices/3333333333333333333333333333333333333333/cea2074831138617"
                        "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64.parquet"
                    ),
                    "rows": 200,
                    "sha256": "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e",
                    "status": "reused",
                    "table": "nama_10_a64",
                },
                {
                    "dataset_id": "eurostat-services-relative-prices",
                    "path": (
                        "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                        "prices/3333333333333333333333333333333333333333/cea2074831138617"
                        "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64_e.parquet"
                    ),
                    "rows": 50,
                    "sha256": "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7",
                    "status": "reused",
                    "table": "nama_10_a64_e",
                },
            ],
            "pipeline_name": "gdp_resilience_silver",
            "run_id": "c0000000000000000000000000000002",
            "schema_version": 1,
            "status": "success",
        },
        "receipts": {
            "gdp_resilience_silver_c0000000000000000000000000000001.json": (
                "0a3fb5930e191d1f88b63391398c4675cf17e1e491005d79686ec63bd698f1a6"
            ),
            "gdp_resilience_silver_c0000000000000000000000000000002.json": (
                "915111c12b43be45e0a3eb59f318de6b8d715d6b2734b3593dfe4a8564e6947a"
            ),
        },
        "replay": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "operation": "gdp_resilience_silver",
                "outputs": [
                    {
                        "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/world-bank-wdi-gdp-resilien"
                            "ce-2026-11-26/1111111111111111111111111111111111111111/fc4e277a3"
                            "fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6/wdi_obse"
                            "rvations.parquet"
                        ),
                        "rows": 8184,
                        "sha256": (
                            "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8"
                        ),
                        "status": "reused",
                        "table": "wdi_observations",
                    },
                    {
                        "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/world-bank-cwon-2024-gdp-re"
                            "silience-2026-11-26/1111111111111111111111111111111111111111/300"
                            "7c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40/cw"
                            "on_observations.parquet"
                        ),
                        "rows": 6006,
                        "sha256": (
                            "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944"
                        ),
                        "status": "reused",
                        "table": "cwon_observations",
                    },
                    {
                        "dataset_id": "eurostat-services-energy-time",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                            "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                            "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10.parquet"
                        ),
                        "rows": 216,
                        "sha256": (
                            "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc"
                        ),
                        "status": "reused",
                        "table": "nama_10_a10",
                    },
                    {
                        "dataset_id": "eurostat-services-energy-time",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                            "me/2222222222222222222222222222222222222222/724ad31cca768e088896"
                            "20043275cc015845c776b5736ad5de614782c78c4221/nama_10_a10_e.parquet"
                        ),
                        "rows": 48,
                        "sha256": (
                            "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6"
                        ),
                        "status": "reused",
                        "table": "nama_10_a10_e",
                    },
                    {
                        "dataset_id": "eurostat-services-relative-prices",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                            "prices/3333333333333333333333333333333333333333/cea2074831138617"
                            "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64.parquet"
                        ),
                        "rows": 200,
                        "sha256": (
                            "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e"
                        ),
                        "status": "reused",
                        "table": "nama_10_a64",
                    },
                    {
                        "dataset_id": "eurostat-services-relative-prices",
                        "path": (
                            "<scratch>/c/silver/gdp-resilience/v1/eurostat-services-relative-"
                            "prices/3333333333333333333333333333333333333333/cea2074831138617"
                            "6c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b/nama_10_a64_e.parquet"
                        ),
                        "rows": 50,
                        "sha256": (
                            "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7"
                        ),
                        "status": "reused",
                        "table": "nama_10_a64_e",
                    },
                ],
                "receipt_path": (
                    "<scratch>/c/manifests/gdp_resilience_silver_c0000000000000000000"
                    "000000000002.json"
                ),
            },
        },
        "verified_files": {
            "raw/README.md": [
                "datasets/eurostat-services-energy-time/raw/README.md",
                "df15fc45c9a3855bfa090eab9c58fedef9a4b761c240ee3a88bdb0859ff10edc",
                55,
            ],
            "raw/nama_10_a10.json": [
                "datasets/eurostat-services-energy-time/raw/nama_10_a10.json",
                "11dba8a14d5947c6fb5b4dd6469e174659cc3572e4f04e37233d5cc2cfa31e5f",
                3711,
            ],
            "raw/nama_10_a10_e.json": [
                "datasets/eurostat-services-energy-time/raw/nama_10_a10_e.json",
                "2184fb328f1960285e1d33e691be8745a982caf869cac9b73b30e945dc28baac",
                1758,
            ],
        },
    },
    "silver_refusals": {
        "commands": [
            {
                "status": 2,
                "stderr": "",
                "stdout": {
                    "error": {
                        "code": "invalid_silver_inputs",
                        "message": "[Errno 2] No such file or directory: '<scratch>/missing.json'",
                    },
                },
            },
            {
                "status": 0,
                "stderr": "",
                "stdout": {
                    "backend": "local",
                    "datasets": [
                        {
                            "bronze_run_id": "b0000000000000000000000000000005",
                            "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                            "manifest_sha256": (
                                "fc4e277a3fe4bcf72376cd769f36d7a63f4fb517e661670c7c37c6a276b0e0b6"
                            ),
                            "objects": 18,
                            "registry_commit": "1111111111111111111111111111111111111111",
                        },
                        {
                            "bronze_run_id": "b0000000000000000000000000000006",
                            "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                            "manifest_sha256": (
                                "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                            ),
                            "objects": 16,
                            "registry_commit": "1111111111111111111111111111111111111111",
                        },
                        {
                            "bronze_run_id": "b0000000000000000000000000000007",
                            "dataset_id": "eurostat-services-energy-time",
                            "manifest_sha256": (
                                "724ad31cca768e08889620043275cc015845c776b5736ad5de614782c78c4221"
                            ),
                            "objects": 3,
                            "registry_commit": "2222222222222222222222222222222222222222",
                        },
                        {
                            "bronze_run_id": "b0000000000000000000000000000008",
                            "dataset_id": "eurostat-services-relative-prices",
                            "manifest_sha256": (
                                "cea20748311386176c571fae047bc1c35c9e0e6582981c249fd52b0a4ff1558b"
                            ),
                            "objects": 2,
                            "registry_commit": "3333333333333333333333333333333333333333",
                        },
                    ],
                    "operation": "gdp_resilience_silver_plan",
                },
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --bronze-summary BRONZE_SUMMARY --receipt-dir "
                    "RECEIPT_DIR [--root ROOT] [--output-root OUTPUT_ROOT] "
                    "[--backend {local,s3}] [--bucket BUCKET] [--endpoint-url "
                    "ENDPOINT_URL] [--region REGION] [--key-prefix KEY_PREFIX] "
                    "[--apply] example-command: error: The local Bronze object store "
                    "must already exist."
                ),
                "stdout": "",
            },
            {
                "status": 1,
                "stderr": "",
                "stdout": {
                    "error": {
                        "code": "silver_error",
                        "message": "Curation incomplete.",
                    },
                },
            },
            {
                "status": 1,
                "stderr": "",
                "stdout": {
                    "error": {
                        "code": "silver_error",
                        "message": "Curation incomplete.",
                    },
                },
            },
            {
                "status": 2,
                "stderr": (
                    "usage: example-command [-h] --sources SOURCES --handoff-dir "
                    "HANDOFF_DIR --bronze-summary BRONZE_SUMMARY --receipt-dir "
                    "RECEIPT_DIR [--root ROOT] [--output-root OUTPUT_ROOT] "
                    "[--backend {local,s3}] [--bucket BUCKET] [--endpoint-url "
                    "ENDPOINT_URL] [--region REGION] [--key-prefix KEY_PREFIX] "
                    "[--apply] example-command: error: the following arguments are "
                    "required: --bronze-summary, --receipt-dir"
                ),
                "stdout": "",
            },
        ],
        "curate": [
            (
                "SilverError: Stored object integrity failure: "
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json"
            ),
            (
                "SilverError: Stored object integrity failure: "
                "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json"
            ),
            "SilverError: Existing immutable Silver output differs.",
        ],
        "prepare": [
            "SilverError: Expected a successful Bronze batch summary.",
            "SilverError: Invalid Bronze batch summary.",
            "SilverError: Require one successful receipt for each of the four snapshots.",
            "SilverError: Invalid Bronze run ID.",
            "SilverError: Bronze receipt identity differs from trusted handoff.",
            "SilverError: Bronze receipt totals do not reconcile.",
            "SilverError: Bronze receipt identity differs from trusted handoff.",
            "SilverError: Bronze receipt identity differs from trusted handoff.",
            "SilverError: Bronze receipt object inventory is incomplete or duplicated.",
            "SilverError: Bronze receipt object differs from trusted handoff.",
            "SilverError: Bronze receipt object differs from trusted handoff.",
            "SilverError: Bronze receipt totals do not reconcile.",
            (
                "FileNotFoundError: [Errno 2] No such file or directory: "
                "'<scratch>/silver-refusal-12/receipts/registry_handoff_ingestion"
                "_b0000000000000000000000000000005.json'"
            ),
        ],
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results() -> Iterator[dict[str, Any]]:
    """The scenarios' results, in a short scratch directory (see ``_layout``)."""
    modules = SimpleNamespace(
        bronze=bronze,
        decode=decode,
        silver=silver,
        silver_cli=silver_cli,
        gold=gold,
        gold_cli=gold_cli,
        handoff=registry_handoff,
        fetch=registry_fetch,
        LocalBlobStore=LocalBlobStore,
        sources=SOURCES,
    )
    with tempfile.TemporaryDirectory(prefix="gdp-") as scratch:
        yield scenarios(modules, Path(scratch))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
