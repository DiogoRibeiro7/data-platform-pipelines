"""Package surface: every module imports, the metadata matches, drivers stay optional."""

from __future__ import annotations

import importlib
import importlib.metadata
import importlib.resources
import pkgutil
import subprocess
import sys
import textwrap
import tomllib
from pathlib import Path

import pytest
from packaging.requirements import Requirement

import data_platform_pipelines

DISTRIBUTION = "data-platform-pipelines"
REPOSITORY = Path(__file__).resolve().parents[1]
MODULES = sorted(
    info.name
    for info in pkgutil.walk_packages(
        data_platform_pipelines.__path__, f"{data_platform_pipelines.__name__}."
    )
)
PACKAGES = (
    "registry",
    "orchestration",
    "serving",
    "gdp_resilience",
    "ons_pay",
    "ons_pay.monitoring",
    "promotion",
    "economic_dashboard",
    "cli",
    "research_refresh",  # P6-9
    "archive",  # P6-9
)
"""The packages that the extraction pull requests move modules into (README.md, "Modules")."""
DRIVERS = (
    "duckdb",
    "fastapi",
    "starlette",
    "uvicorn",
    "pymongo",
    "bson",
    "psycopg",
    "psycopg_binary",
    "pydantic",
    "pydantic_core",
    "boto3",
    "botocore",
    "s3transfer",
    "pyarrow",
    # P6-10 Composed CLI: the drivers of connectors' provider commands
    "pymysql",
    "google",
    "grpc",
)
"""Drivers and SDKs that pipelines use, or may use, only when a command needs them."""


def _pyproject() -> dict[str, object]:
    with (REPOSITORY / "pyproject.toml").open("rb") as file:
        return tomllib.load(file)


def _run(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *MODULES],
        capture_output=True,
        text=True,
        check=False,
    )


def _requirement(prefix: str) -> list[str]:
    requirements = importlib.metadata.requires(DISTRIBUTION) or []
    return [item for item in requirements if item.lower().startswith(prefix.lower())]


def test_version_matches_the_distribution_and_pyproject() -> None:
    poetry = _pyproject()["tool"]
    assert isinstance(poetry, dict)
    assert importlib.metadata.version(DISTRIBUTION) == poetry["poetry"]["version"]


def test_the_distribution_requires_core_connectors_and_dataexcept_by_tag() -> None:
    """The lab's own requirements: core with manifest, connectors with s3 and postgresql."""
    assert _requirement("data-platform-core") == [
        "data-platform-core[manifest] @ "
        "git+https://github.com/DiogoRibeiro7/data-platform-core.git@v0.2.1"
    ]
    assert _requirement("data-platform-connectors") == [
        "data-platform-connectors[postgresql,s3] @ "
        "git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.2.1"
    ]
    assert _requirement("dataexcept") == ["DataExcept (==1.2.0)"]


def test_the_distribution_requires_the_lakehouse_by_tag_with_the_same_core_and_connectors() -> None:
    """P6-9: the lakehouse, without extras. Two tags of one package cannot be installed together,
    so the core and connectors tags the lakehouse requires are the ones required here."""
    assert _requirement("data-platform-lakehouse") == [
        "data-platform-lakehouse @ "
        "git+https://github.com/DiogoRibeiro7/data-platform-lakehouse.git@v0.4.0"
    ]
    lakehouse = importlib.metadata.requires("data-platform-lakehouse") or []
    for name in ("data-platform-core", "data-platform-connectors"):
        (ours,) = _requirement(name)
        (theirs,) = [item for item in lakehouse if item.lower().startswith(name)]
        assert theirs.split(" @ ")[1] == ours.split(" @ ")[1], name


def test_the_distribution_offers_every_planned_extra_with_the_lab_s_constraints() -> None:
    assert _requirement("duckdb") == [
        "duckdb (>=2.0.1,<3.0) ; "
        'extra == "analytics" or extra == "serving" or extra == "motherduck"'
    ]
    assert _requirement("fastapi") == ['fastapi (>=0.120,<1.0) ; extra == "serving"']
    assert _requirement("uvicorn") == ['uvicorn (>=0.38,<1.0) ; extra == "serving"']
    assert _requirement("psycopg") == ['psycopg[binary] (>=3.2,<4.0) ; extra == "postgresql"']
    assert _requirement("pymongo") == ['pymongo (>=4.10,<5.0) ; extra == "mongodb"']
    assert _requirement("boto3") == ['boto3 (>=1.40,<2.0) ; extra == "s3"']
    assert _requirement("pymysql") == ['pymysql (>=1.1,<2.0) ; extra == "mysql" or extra == "tidb"']
    assert _requirement("google-") == [
        'google-auth (>=2.40,<3.0) ; extra == "bigquery" or extra == "firestore" or extra == "gcp"',
        'google-cloud-bigquery (>=3.30,<4.0) ; extra == "bigquery" or extra == "gcp"',
        'google-cloud-firestore (>=2.20,<3.0) ; extra == "firestore" or extra == "gcp"',
    ]
    assert _requirement("pyarrow") == [
        "pyarrow (>=17.0.0) ; "
        'extra == "motherduck" or extra == "bigquery" or extra == "gcp" or extra == "parquet"'
    ]
    metadata = importlib.metadata.metadata(DISTRIBUTION)
    assert sorted(metadata.get_all("Provides-Extra") or []) == [
        "analytics",
        "bigquery",
        "firestore",
        "gcp",
        "mongodb",
        "motherduck",
        "mysql",
        "parquet",
        "postgresql",
        "s3",
        "serving",
        "tidb",
    ]


def test_each_connectors_extra_here_installs_what_connectors_extra_installs() -> None:
    """P6-10: the provider commands need connectors' extras. Poetry cannot add extras to a
    required dependency, so each extra here names the drivers of connectors' extra of the same
    name, with connectors' constraints; ``tidb`` (the lab's name) is connectors' ``mysql``."""

    def drivers(distribution: str, extra: str) -> set[str]:
        found = set()
        for item in importlib.metadata.requires(distribution) or []:
            requirement = Requirement(item)
            if requirement.marker is not None and requirement.marker.evaluate({"extra": extra}):
                extras = ",".join(sorted(requirement.extras))
                found.add(f"{requirement.name.lower()}[{extras}]{requirement.specifier}")
        return found

    extras = {name: name for name in ("bigquery", "firestore", "gcp", "motherduck", "mysql")}
    extras |= {name: name for name in ("parquet", "mongodb", "postgresql", "s3")}
    for ours, theirs in {**extras, "tidb": "mysql"}.items():
        assert drivers(DISTRIBUTION, ours), ours
        assert drivers(DISTRIBUTION, ours) == drivers("data-platform-connectors", theirs), ours


def test_the_lock_holds_the_lab_s_engine_versions() -> None:
    """DuckDB and pyarrow decide the bytes of curated files, so they match the lab's lock."""
    lock = tomllib.loads((REPOSITORY / "poetry.lock").read_text(encoding="utf-8"))
    versions = {package["name"]: package["version"] for package in lock["package"]}
    assert (versions["duckdb"], versions["pyarrow"]) == ("2.0.1", "26.0.1")


def test_the_package_ships_its_type_marker() -> None:
    marker = importlib.resources.files("data_platform_pipelines").joinpath("py.typed")
    assert marker.is_file()


def test_the_planned_packages_exist() -> None:
    root = Path(data_platform_pipelines.__file__ or "").parent
    for package in PACKAGES:
        assert root.joinpath(*package.split("."), "__init__.py").is_file(), package


@pytest.mark.parametrize("name", MODULES)
def test_every_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_importing_every_module_loads_no_driver() -> None:
    """Drivers are imported on first use, never at module import, even when installed."""
    result = _run(
        f"""
        import importlib, sys
        for name in sys.argv[1:]:
            importlib.import_module(name)
        loaded = {{name.split(".")[0] for name in sys.modules}}
        assert not loaded & set({DRIVERS!r}), sorted(loaded & set({DRIVERS!r}))
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_any_driver() -> None:
    """With no extra installed at all, every module still imports."""
    result = _run(
        f"""
        import importlib, sys
        for driver in {DRIVERS!r}:
            sys.modules[driver] = None  # as if no extra were installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        """
    )
    assert result.returncode == 0, result.stderr
