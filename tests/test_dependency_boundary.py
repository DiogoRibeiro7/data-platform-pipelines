"""Pipelines import the standard library, core, connectors, lakehouse, DataExcept and drivers.

Every module under ``src/data_platform_pipelines`` is parsed, not imported, so an import inside a
function, under ``TYPE_CHECKING``, behind ``try`` or through ``importlib`` is checked as well.
Each driver is allowed only in the modules listed for it in ``OPTIONAL_IMPORTS``, and only if one
of this package's extras installs it; every other third-party package is refused, as is any
package added later without changing this test. The lab (``data_platform_lab``), the private
control plane (``data_platform_ops``) and the access SDK (``data_platform_access``) are refused
by name, and so are relative imports: the lab's compatibility shims need every import here to be
absolute. An import of a computed name is refused everywhere except in the command dispatcher,
whose table names modules of this package only (``tests/test_cli.py``).
"""

from __future__ import annotations

import ast
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path

import pytest

PACKAGE = "data_platform_pipelines"
REPOSITORY = Path(__file__).resolve().parents[1]
SOURCE_ROOT = REPOSITORY / "src" / PACKAGE
ALLOWED = frozenset(
    {
        PACKAGE,
        "data_platform_core",
        "data_platform_connectors",
        "data_platform_lakehouse",  # since P6-9
        "dataexcept",
    }
)
"""Top-level packages every module may import, besides the standard library."""
REFUSED = ("data_platform_lab", "data_platform_ops", "data_platform_access")
"""Packages that must never be imported: the lab, the private control plane, the access SDK."""
DRIVER_DISTRIBUTIONS = {
    "duckdb": "duckdb",
    "fastapi": "fastapi",
    "uvicorn": "uvicorn",
    "psycopg": "psycopg",
    "pymongo": "pymongo",
    "bson": "pymongo",
    "boto3": "boto3",
    "botocore": "boto3",
    # pydantic comes with FastAPI (the serving extra), which builds its models on it.
    "pydantic": "fastapi",
}
"""Each driver's top-level import name -> the distribution an extra of this package installs."""
OPTIONAL_IMPORTS: tuple[tuple[str, str], ...] = (
    # Each extraction pull request adds its (driver, module) pairs under its own heading, so
    # parallel pull requests never edit the same lines, for example:
    #     ("psycopg", f"{PACKAGE}.serving.postgres_service"),
    # P6-1 Foundations
    ("psycopg", f"{PACKAGE}.serving.postgres_service"),
    ("psycopg", f"{PACKAGE}.serving.postgres_service_cli"),
    # P6-2 GDP data path
    ("duckdb", f"{PACKAGE}.gdp_resilience.silver"),
    # P6-3 GDP serving and deploy
    ("duckdb", f"{PACKAGE}.gdp_resilience.postgres"),
    ("fastapi", f"{PACKAGE}.gdp_resilience.reader_api"),
    ("fastapi", f"{PACKAGE}.gdp_resilience.reader_cli"),
    ("psycopg", f"{PACKAGE}.gdp_resilience.deploy"),
    ("psycopg", f"{PACKAGE}.gdp_resilience.postgres"),
    ("psycopg", f"{PACKAGE}.gdp_resilience.postgres_cli"),
    ("psycopg", f"{PACKAGE}.gdp_resilience.reader"),
    ("uvicorn", f"{PACKAGE}.gdp_resilience.reader_cli"),
    # P6-4 ONS refresh and monitoring
    ("duckdb", f"{PACKAGE}.ons_pay.catalog"),
    ("duckdb", f"{PACKAGE}.ons_pay.curation"),
    # P6-5a ONS publication
    ("duckdb", f"{PACKAGE}.ons_pay.publish_plan"),
    ("psycopg", f"{PACKAGE}.ons_pay.publish_cli"),
    ("pymongo", f"{PACKAGE}.ons_pay.publish_cli"),
    # P6-5b ONS serving and releases
    ("duckdb", f"{PACKAGE}.ons_pay.compare"),
    ("fastapi", f"{PACKAGE}.ons_pay.api"),
    ("psycopg", f"{PACKAGE}.ons_pay.postgres_catalog"),
    ("pydantic", f"{PACKAGE}.ons_pay.api"),
    ("uvicorn", f"{PACKAGE}.ons_pay.serving_cli"),
    # P6-6 ONS alerting
    # P6-7 Promotion
    ("psycopg", f"{PACKAGE}.ons_pay.postgres_cli"),
    ("psycopg", f"{PACKAGE}.promotion.neon"),
    # P6-8 Economic dashboard
    # P6-9 Research refresh
    ("duckdb", f"{PACKAGE}.archive.adapters"),
    # P6-10 Composed CLI
)
"""``(driver, module)`` pairs: a driver may be imported only by the modules paired with it."""
DRIVER_MODULES: Mapping[str, frozenset[str]] = {
    driver: frozenset(module for name, module in OPTIONAL_IMPORTS if name == driver)
    for driver in {driver for driver, _ in OPTIONAL_IMPORTS}
}
DYNAMIC_IMPORTS = frozenset({f"{PACKAGE}.cli.main"})
"""Modules that may import a computed module name."""
DYNAMIC = "<dynamic import>"


def _module_name(path: Path) -> str:
    parts = path.relative_to(SOURCE_ROOT.parent).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _imported_names(tree: ast.AST) -> list[tuple[int, str]]:
    """Return ``(line, module name)`` for every import, including dynamic and relative ones."""
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend((node.lineno, alias.name) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                found.append((node.lineno, "." * node.level + (node.module or "")))
            elif node.module is not None:
                found.append((node.lineno, node.module))
        elif isinstance(node, ast.Call) and node.args:
            function = node.func
            name = (
                function.attr
                if isinstance(function, ast.Attribute)
                else function.id
                if isinstance(function, ast.Name)
                else None
            )
            target = node.args[0]
            if name in {"import_module", "__import__"}:
                if isinstance(target, ast.Constant) and isinstance(target.value, str):
                    found.append((node.lineno, target.value))
                else:
                    found.append((node.lineno, DYNAMIC))
    return found


def violations(
    source: str, module: str, driver_modules: Mapping[str, frozenset[str]] = DRIVER_MODULES
) -> list[str]:
    """Describe every import in ``source`` (the text of ``module``) that pipelines may not make."""
    problems: list[str] = []
    for line, name in _imported_names(ast.parse(source)):
        if name == DYNAMIC:
            if module not in DYNAMIC_IMPORTS:
                problems.append(f"{module}:{line} imports a computed module name")
            continue
        if name.startswith("."):
            problems.append(f"{module}:{line} uses a relative import ({name})")
            continue
        top = name.split(".", 1)[0]
        if top in REFUSED:
            problems.append(f"{module}:{line} imports the refused package {name}")
            continue
        if top in ALLOWED or top in sys.stdlib_module_names:
            continue
        if module in driver_modules.get(top, frozenset()):
            continue
        problems.append(f"{module}:{line} imports {name}")
    return problems


def _sources() -> list[Path]:
    return sorted(SOURCE_ROOT.rglob("*.py"))


def _extras() -> dict[str, list[str]]:
    with (REPOSITORY / "pyproject.toml").open("rb") as file:
        extras: dict[str, list[str]] = tomllib.load(file)["tool"]["poetry"]["extras"]
    return extras


def test_the_scan_sees_the_whole_package() -> None:
    modules = {_module_name(path) for path in _sources()}
    assert {
        PACKAGE,
        f"{PACKAGE}.registry",
        f"{PACKAGE}.orchestration",
        f"{PACKAGE}.serving",
        f"{PACKAGE}.gdp_resilience",
        f"{PACKAGE}.ons_pay",
        f"{PACKAGE}.ons_pay.monitoring",
        f"{PACKAGE}.promotion",
        f"{PACKAGE}.economic_dashboard",
        f"{PACKAGE}.cli",
        f"{PACKAGE}.cli.main",
    } <= modules


def test_the_scan_sees_the_dispatcher_s_dynamic_import() -> None:
    source = (SOURCE_ROOT / "cli" / "main.py").read_text(encoding="utf-8")
    assert DYNAMIC in {name for _, name in _imported_names(ast.parse(source))}


@pytest.mark.parametrize("path", _sources(), ids=_module_name)
def test_module_imports_only_what_its_layer_allows(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    assert violations(source, _module_name(path)) == []


@pytest.mark.parametrize(
    "path", sorted(SOURCE_ROOT.rglob("__init__.py")), ids=lambda path: path.parent.name
)
def test_package_init_modules_hold_their_docstring_only(path: Path) -> None:
    """Importing a package never loads a driver: ``__init__`` modules hold a docstring only."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    assert ast.get_docstring(tree)
    assert len(tree.body) == 1, "a package __init__ holds its docstring only"
    assert not [node for node in ast.walk(tree) if isinstance(node, ast.Import | ast.ImportFrom)]


def test_every_driver_is_installed_by_an_extra() -> None:
    installed = {name for names in _extras().values() for name in names}
    assert set(DRIVER_DISTRIBUTIONS.values()) <= installed


def test_every_listed_driver_and_module_exists() -> None:
    assert len(set(OPTIONAL_IMPORTS)) == len(OPTIONAL_IMPORTS), "a pair is listed twice"
    for driver, module in OPTIONAL_IMPORTS:
        assert driver in DRIVER_DISTRIBUTIONS, f"{driver} is not a driver an extra installs"
        path = SOURCE_ROOT.joinpath(*module.split(".")[1:]).with_suffix(".py")
        assert path.is_file(), f"{module} does not exist"


@pytest.mark.parametrize("package", REFUSED)
def test_the_check_refuses_the_lab_the_control_plane_and_access(package: str) -> None:
    for source in (
        f"import {package}\n",
        f"from {package}.config import settings\n",
        f"def f():\n    from {package} import x\n",
        f"from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import {package}.x\n",
        f"import importlib\nimportlib.import_module('{package}.storage')\n",
    ):
        for module in (f"{PACKAGE}.registry.cli", f"{PACKAGE}.cli.main"):
            assert violations(source, module, {package: frozenset({module})})


@pytest.mark.parametrize(
    ("source", "module"),
    [
        ("import duckdb\n", f"{PACKAGE}.gdp_resilience.silver"),
        ("from fastapi import FastAPI\n", f"{PACKAGE}.ons_pay.api"),
        ("import uvicorn\n", f"{PACKAGE}.ons_pay.serving_cli"),
        ("def f():\n    import psycopg\n", f"{PACKAGE}.serving.postgres_service"),
        ("from pymongo import MongoClient\n", f"{PACKAGE}.ons_pay.publish_sinks"),
        ("from bson import ObjectId\n", f"{PACKAGE}.ons_pay.publish_sinks"),
        ("import boto3\n", f"{PACKAGE}.registry.cli"),
        ("from botocore.config import Config\n", f"{PACKAGE}.registry.cli"),
        ("import importlib\nimportlib.import_module('duckdb')\n", f"{PACKAGE}.ons_pay.curation"),
        ("import pyarrow\n", f"{PACKAGE}.gdp_resilience.gold"),
        ("import pandas\n", f"{PACKAGE}.ons_pay.monitoring.monitor"),
        ("import pyiceberg\n", f"{PACKAGE}.registry.handoff"),
        ("from . import handoff\n", f"{PACKAGE}.registry"),
        ("from .handoff import HandoffError\n", f"{PACKAGE}.registry.fetch"),
        ("import importlib\nimportlib.import_module(name)\n", f"{PACKAGE}.ons_pay.publish_cli"),
        ("__import__(name)\n", f"{PACKAGE}.registry.cli"),
    ],
)
def test_the_check_refuses_drivers_computed_names_and_relative_imports(
    source: str, module: str
) -> None:
    # No pairs: the examples name modules that extraction pull requests do pair with a driver.
    assert violations(source, module, {})


def test_the_check_allows_a_driver_only_in_the_modules_paired_with_it() -> None:
    pairs = {"duckdb": frozenset({f"{PACKAGE}.gdp_resilience.silver"})}
    source = "from importlib import import_module\nduckdb = import_module('duckdb')\n"
    assert violations(source, f"{PACKAGE}.gdp_resilience.silver", pairs) == []
    assert violations(source, f"{PACKAGE}.gdp_resilience.gold", pairs)
    assert violations("import fastapi\n", f"{PACKAGE}.gdp_resilience.silver", pairs)


def test_the_check_allows_the_standard_library_core_connectors_and_dataexcept() -> None:
    source = (
        "from __future__ import annotations\n"
        "import json, os.path\n"
        "from collections.abc import Mapping\n"
        "from data_platform_core.arguments import ArgumentError, SafeParser\n"
        "from data_platform_core.observability import textfile\n"
        "from data_platform_connectors.object_storage.local import BlobStore\n"
        "from data_platform_connectors.relational.postgresql.neon import neon_connection_urls\n"
        "from data_platform_pipelines.registry.handoff import HandoffError\n"
        "from dataexcept import StorageError\n"
        "import importlib\n"
        "importlib.import_module('data_platform_pipelines.registry.cli')\n"
    )
    assert violations(source, f"{PACKAGE}.registry.fetch") == []


def test_only_the_dispatcher_may_import_a_computed_name() -> None:
    source = "from importlib import import_module\nmodule = import_module(name)\n"
    assert violations(source, f"{PACKAGE}.cli.main") == []
    assert violations(source, f"{PACKAGE}.cli") != []
