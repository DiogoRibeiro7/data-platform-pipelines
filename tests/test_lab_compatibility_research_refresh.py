"""Byte-equality with data-platform-lab for the P6-9 modules: the research refresh, and the
archive definitions and adapters.

A reviewed refresh job is identified by the SHA-256 of its bytes and pins the SHA-256 of its
inventory, registry catalogue and recipe; the refresh curates the pinned raw files, publishes
them to the research archive under a catalogue identity, and accepts that identity under the
job's key. The adapters turn a curated ONS vintage and a prepared GDP deployment into archive
manifests, whose identities articles pin. None of these identities, reports, refusals or
command outputs may change when the lab starts importing these modules from here.

Every expected value below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a
``git archive`` export, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1, on Python 3.13),
and frozen here. The scenario code is shared: it is the code that ran against the lab. The
registry, its files, the job and the definition in the candidate checks are synthetic; the ONS
and GDP inputs are P6-4's and P6-2's synthetic sources, curated and prepared with fixed clocks
and run identifiers (``tests/test_lab_compatibility_ons_refresh.py``,
``test_lab_compatibility_gdp.py`` and ``test_lab_compatibility_gdp_serving.py``). Archives are
local directories, and no command is given credentials. Paths under the scratch directory are
given a neutral name, since they differ per run and per platform.

Commands are compared on their exit status, their output and the last line of their errors.
The line before an argparse error is the usage, and the lab's ``research-data`` usage lists one
operation more: ``resolve``, for article contracts, which stays in the lab.
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import importlib
import io
import json
import shutil
import tempfile
from collections.abc import Callable, Iterator
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
import test_lab_compatibility_gdp as gdp_compatibility
import test_lab_compatibility_gdp_serving as serving_compatibility
import test_lab_compatibility_ons_refresh as ons_compatibility
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_lakehouse.archive import catalogue
from data_platform_lakehouse.raw import mirror

from data_platform_pipelines.archive import adapters, adapters_cli, definitions
from data_platform_pipelines.archive import cli as research_cli
from data_platform_pipelines.gdp_resilience import (
    bronze,
    deploy,
    deploy_cli,
    gold,
    gold_cli,
    postgres,
    silver,
)
from data_platform_pipelines.ons_pay import curation
from data_platform_pipelines.registry import fetch as registry_fetch
from data_platform_pipelines.registry import handoff as registry_handoff
from data_platform_pipelines.research_refresh import cli as refresh_cli
from data_platform_pipelines.research_refresh import refresh

pytest.importorskip("duckdb")

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# orchestration/research_refresh.py, orchestration/research_refresh_cli.py,
# research/definitions.py, research/adapters.py and research/adapters_cli.py at SOURCE_COMMIT,
# and its research-data command (research/cli.py, with the operations the lab's package root
# registers). ``scenarios`` takes ``modules`` and an empty scratch directory. ``modules`` holds
# the modules it drives, in the roles the lab's play: ``refresh``, ``refresh_cli``,
# ``definitions``, ``adapters``, ``adapters_cli`` and ``research_cli``; the archive modules they
# build on, ``catalogue`` (the research catalogue) and ``raw`` (the raw resolver); P6-2's to
# P6-4's roles ``bronze``, ``silver``, ``gold``, ``gold_cli``, ``deploy``, ``deploy_cli``,
# ``postgres``, ``curation`` (the ONS curation), ``handoff``, ``fetch`` and ``LocalBlobStore``;
# and ``gdp``, ``serving`` and ``ons``, the scenario code of tests/test_lab_compatibility_gdp.py,
# test_lab_compatibility_gdp_serving.py and test_lab_compatibility_ons_refresh.py, whose
# synthetic inputs and helpers these scenarios use.

COMMIT = "4" * 40
"""The synthetic registry commit that the inventory names and the job pins."""
PRICES = "example-prices"
POPULATION = "example-population"
RESTRICTED = "example-restricted"
FILES = {
    f"datasets/{PRICES}/raw/2023.csv": (
        b"year,region,price,provisional\n2023,North,101.5,false\n2023,South,99.25,false\n"
    ),
    f"datasets/{PRICES}/raw/2024.csv": (
        b"year,region,price,provisional\n2024,North,104.0,true\n2024,South,,true\n"
    ),
    f"datasets/{POPULATION}/raw/population.csv": (
        b"year,population\n2022,1000\n2023,1015\n2024,1031\n"
    ),
    f"datasets/{POPULATION}/README.md": b"# Example population\n\nNot selected by the recipe.\n",
    f"datasets/{RESTRICTED}/raw/values.csv": b"year,value\n2024,1.0\n",
}
"""The synthetic registry's files, by path."""
LICENCE = {"name": "CC BY 4.0", "url": "https://creativecommons.org/licenses/by/4.0/"}


def _column(name: str, kind: str, nullable: bool = False) -> dict[str, Any]:
    return {"name": name, "type": kind, "nullable": nullable}


TABLES: list[dict[str, Any]] = [
    {
        "dataset_id": f"{PRICES}.regional_price",
        "sources": [f"datasets/{PRICES}/raw/2023.csv", f"datasets/{PRICES}/raw/2024.csv"],
        "format": "csv",
        "columns": [
            _column("year", "INTEGER"),
            _column("region", "VARCHAR"),
            _column("price", "DOUBLE", True),
            _column("provisional", "BOOLEAN"),
        ],
        "grain": ["year", "region"],
        "expected_rows": 4,
    },
    {
        "dataset_id": f"{POPULATION}.annual",
        "sources": [f"datasets/{POPULATION}/raw/population.csv"],
        "format": "csv",
        "columns": [_column("year", "INTEGER"), _column("population", "BIGINT")],
        "grain": ["year"],
    },
]
"""The recipe's tables: two sources in one table, and a table without an expected row count."""
RESTRICTED_TABLES: list[dict[str, Any]] = [
    {
        "dataset_id": f"{RESTRICTED}.values",
        "sources": [f"datasets/{RESTRICTED}/raw/values.csv"],
        "format": "csv",
        "columns": [_column("year", "INTEGER"), _column("value", "DOUBLE", True)],
        "grain": ["year"],
    }
]
"""A table from a dataset that the catalogue does not allow to be redistributed."""


def _json(value: Any) -> bytes:
    """``value`` as a reviewed document holds it: indented JSON, LF line ends."""
    return (json.dumps(value, indent=2) + "\n").encode("utf-8")


def _value(modules: Any, value: Any, scratch: Path) -> Any:
    """``value`` as JSON holds it, with paths as text and the scratch directory neutral."""
    return json.loads(modules.gdp._neutral(json.dumps(value, default=str), scratch))


def _command(
    modules: Any, main: Callable[..., Any], argv: list[str], scratch: Path
) -> dict[str, Any]:
    """A command's exit status, its output (as JSON if it is JSON) and its last error line, with
    the choices an argparse error lists unquoted (P6-2's ``_usage``).

    The command gets no environment variables, so no credentials.
    """
    out, err = io.StringIO(), io.StringIO()
    status: Any = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            main(argv, environ={})
        except SystemExit as stop:
            status = stop.code
    stdout: Any = modules.gdp._neutral(out.getvalue(), scratch)
    with contextlib.suppress(ValueError):
        stdout = json.loads(stdout)
    lines = err.getvalue().strip().splitlines()
    stderr = modules.gdp._usage(modules.gdp._neutral(lines[-1], scratch)) if lines else ""
    return {"status": status, "stdout": stdout, "stderr": stderr}


def _documents(root: Path) -> dict[str, Any]:
    """Every JSON document under ``root``, parsed, by its relative path."""
    return {
        path.relative_to(root).as_posix(): json.loads(path.read_bytes())
        for path in sorted(root.rglob("*.json"))
    }


def _summary(result: dict[str, Any]) -> dict[str, Any]:
    """A command result whose output's ``tables`` are given as their count and the SHA-256 of
    their JSON: they describe an archive manifest that is compared in full."""
    stdout = result["stdout"]
    if isinstance(stdout, dict) and "tables" in stdout:
        tables = json.dumps(stdout["tables"], sort_keys=True).encode("utf-8")
        stdout = {**stdout, "tables": [len(stdout["tables"]), hashlib.sha256(tables).hexdigest()]}
    return {**result, "stdout": stdout}


@contextlib.contextmanager
def _changed_file(path: Path, payload: bytes) -> Iterator[None]:
    """``path`` holds ``payload`` for the duration, and its own bytes again after."""
    saved = path.read_bytes()
    path.write_bytes(payload)
    try:
        yield
    finally:
        path.write_bytes(saved)


def _dataset(dataset: str, title: str, redistribution: str) -> dict[str, Any]:
    return {
        "id": dataset,
        "path": f"datasets/{dataset}",
        "title": title,
        "description": f"{title}, synthetic values",
        "snapshot": "2024",
        "source": {"publisher": "Example publisher", "url": f"https://example.org/{dataset}"},
        "license": {**LICENCE, "redistribution": redistribution},
    }


def _registry(modules: Any, directory: Path) -> None:
    """Write the synthetic registry's inventory, catalogue and recipes under ``inputs``, and a
    raw cache holding its files under ``cache``."""
    inputs = directory / "inputs"
    inputs.mkdir(parents=True)
    files = []
    for path, payload in FILES.items():
        pin = modules.raw.RawPin(hashlib.sha256(payload).hexdigest(), len(payload))
        target = directory / "cache" / pin.key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        files.append(
            {
                "dataset_id": path.split("/")[1],
                "path": path,
                "sha256": pin.sha256,
                "bytes": pin.size_bytes,
                "key": pin.key,
            }
        )
    documents = {
        "inventory.json": {
            "commit": COMMIT,
            "key_format": "sha256/<sha256 of the file bytes>",
            "files": files,
        },
        "catalog.json": {
            "schema_version": 1,
            "datasets": [
                _dataset(PRICES, "Example regional prices", "allowed"),
                _dataset(POPULATION, "Example population", "allowed"),
                _dataset(RESTRICTED, "Example restricted values", "not-allowed"),
            ],
        },
        "recipe.json": {"schema_version": 1, "tables": TABLES},
        "restricted.recipe.json": {"schema_version": 1, "tables": RESTRICTED_TABLES},
        "nullable-grain.recipe.json": {
            "schema_version": 1,
            "tables": [{**TABLES[1], "columns": [_column("year", "INTEGER", True)]}],
        },
    }
    for name, document in documents.items():
        (inputs / name).write_bytes(_json(document))


def _job(directory: Path, name: str = "refresh.json", recipe: str = "recipe.json") -> Path:
    """Write a reviewed job that pins the registry's inventory, catalogue and ``recipe``."""
    document: dict[str, Any] = {"schema_version": 1, "registry_commit": COMMIT}
    for field, file in (
        ("inventory", "inventory.json"),
        ("catalog", "catalog.json"),
        ("recipe", recipe),
    ):
        payload = (directory / "inputs" / file).read_bytes()
        document[field] = {"path": f"inputs/{file}", "sha256": hashlib.sha256(payload).hexdigest()}
    path = directory / name
    path.write_bytes(_json(document))
    return path


# The scenarios.


def definition_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The model definitions, their columns and units, and the ``models`` report and command."""
    definitions = modules.definitions
    models = modules.adapters_cli.models()
    with modules.gdp._command_line():
        command = _command(modules, modules.research_cli.main, ["models"], scratch)
    return {
        "ons": definitions.ONS,
        "ids": list(definitions.DEFINITIONS),
        "models": models,
        "command": [command["status"], command["stdout"] == models, command["stderr"]],
    }


def job_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """A job's identity and pins, the plan command, and what reading a job refuses."""
    refresh, gdp = modules.refresh, modules.gdp
    directory = scratch / "job"
    _registry(modules, directory)
    path = _job(directory)
    job = refresh.read_job(path)
    document = json.loads(path.read_bytes())
    canonical = directory / "canonical.json"
    canonical.write_bytes(modules.catalogue.canonical(document))
    same = refresh.read_job(canonical)
    results: dict[str, Any] = {
        "inputs": {
            item.name: hashlib.sha256(item.read_bytes()).hexdigest()
            for item in sorted((directory / "inputs").iterdir())
        },
        "job": path.read_bytes().decode("utf-8"),
        "job_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "describe": job.describe(),
        "key": job.key,
        "paths": _value(
            modules, [job.inventory_manifest, job.registry_catalog, job.recipe], scratch
        ),
        "canonical": [
            same.identity,
            same.key,
            same.describe() == {**job.describe(), "job_sha256": same.identity},
        ],
    }

    def variant(name: str, value: Any) -> str:
        """What reading a job of ``value``, beside the reviewed one, raises."""
        target = directory / f"{name}.json"
        target.write_bytes(value if isinstance(value, bytes) else _json(value))
        return cast(str, gdp._outcome(partial(refresh.read_job, target), scratch))

    def changed(*keys: Any, value: Any = gdp.DELETE) -> Any:
        return gdp._changed(document, keys, value)

    paths = {
        "parent": "../job/inputs/recipe.json",
        "absolute": "/inputs/recipe.json",
        "dot": "inputs/./recipe.json",
        "empty_part": "inputs//recipe.json",
        "trailing_slash": "inputs/recipe.json/",
        "backslash": "inputs\\recipe.json",
        "drive": "C:inputs/recipe.json",
        "missing": "inputs/missing.json",
        "directory": "inputs",
    }
    restricted = _job(directory, "restricted.json", "restricted.recipe.json")
    nullable = _job(directory, "nullable-grain.json", "nullable-grain.recipe.json")
    results["refusals"] = {
        "not_an_object": variant("a", []),
        "version_2": variant("b", changed("schema_version", value=2)),
        "version_true": variant("c", changed("schema_version", value=True)),
        "extra_field": variant("d", {**document, "note": "reviewed"}),
        "no_recipe": variant("e", changed("recipe")),
        "commit_type": variant("f", changed("registry_commit", value=40)),
        "short_commit": variant("g", changed("registry_commit", value="4" * 39)),
        "other_commit": variant("h", changed("registry_commit", value="5" * 40)),
        "input_not_an_object": variant("i", changed("recipe", value="inputs/recipe.json")),
        "input_field": variant("j", changed("recipe", "size_bytes", value=1)),
        "input_path_type": variant("k", changed("recipe", "path", value=["inputs"])),
        **{
            f"path_{name}": variant(f"path-{name}", changed("recipe", "path", value=value))
            for name, value in paths.items()
        },
        "digest": variant("l", changed("recipe", "sha256", value="0" * 64)),
        "digest_upper": variant(
            "m", changed("recipe", "sha256", value=document["recipe"]["sha256"].upper())
        ),
        "digest_type": variant("n", changed("recipe", "sha256", value=None)),
        "catalogue_digest": variant("o", changed("catalog", "sha256", value="1" * 64)),
        "restricted": gdp._outcome(partial(refresh.read_job, restricted), scratch),
        "nullable_grain": gdp._outcome(partial(refresh.read_job, nullable), scratch),
    }
    with gdp._command_line():
        results["plan"] = _command(
            modules, modules.refresh_cli.main, ["plan", "--job", str(path)], scratch
        )
        results["plan_canonical"] = _command(
            modules, modules.refresh_cli.main, ["plan", "--job", str(canonical)], scratch
        )
        results["plan_refused"] = _command(
            modules, modules.refresh_cli.main, ["plan", "--job", str(restricted)], scratch
        )
    return results


def refresh_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Publication, verification and reuse, the archive they leave, and what they refuse."""
    refresh, gdp, raw = modules.refresh, modules.gdp, modules.raw
    directory = scratch / "refresh"
    _registry(modules, directory)
    job = refresh.read_job(_job(directory))
    root, work = directory / "archive", directory / "work"
    archive = modules.LocalBlobStore(root)
    results: dict[str, Any] = {
        "published": refresh.refresh(job, raw.RawResolver(directory / "cache"), archive, work),
        "work_after": sorted(item.name for item in work.iterdir()),
        "archive": modules.serving._listing(root),
        "documents": _documents(root),
        "verified": refresh.verify_refresh(job, archive),
    }
    empty = directory / "empty-cache"
    results["reused"] = refresh.refresh(job, raw.RawResolver(empty), archive, work)
    results["reused_left"] = [empty.exists(), sorted(item.name for item in work.iterdir())]
    results["reused_archive"] = modules.serving._listing(root) == results["archive"]

    def outcome(function: Callable[[], Any]) -> str:
        return cast(str, gdp._outcome(function, scratch))

    def copy(name: str) -> Any:
        target = directory / name
        shutil.copytree(root, target)
        return modules.LocalBlobStore(target)

    keys = sorted(results["archive"])
    artifact = next(key for key in keys if key.startswith(modules.catalogue.ARTIFACT_PREFIX))
    (acceptance,) = [key for key in keys if key.startswith("refresh/")]
    (manifest,) = [key for key in keys if key.startswith("catalog")]
    identity = results["published"]["catalog_sha256"]

    def acceptance_record(**changes: Any) -> bytes:
        record = {"schema_version": 1, "job_sha256": job.identity, "catalog_sha256": identity}
        return cast(bytes, modules.catalogue.canonical({**record, **changes}))

    refusals: dict[str, Any] = {}
    corrupt = copy("corrupt-artifact")
    corrupt.put_bytes(artifact, b"wrong bytes")
    refusals["artifact_verify"] = outcome(partial(refresh.verify_refresh, job, corrupt))
    refusals["artifact_refresh"] = outcome(
        partial(refresh.refresh, job, raw.RawResolver(empty), corrupt, work)
    )
    refusals["artifact_kept"] = corrupt.get_bytes(artifact) == b"wrong bytes"
    for name, payload in (
        ("acceptance_indented", _json(json.loads(acceptance_record()))),
        ("acceptance_other_job", acceptance_record(job_sha256="2" * 64)),
        ("acceptance_other_catalogue", acceptance_record(catalog_sha256="3" * 64)),
        ("acceptance_schema", acceptance_record(schema_version=2)),
        ("acceptance_not_json", b"accepted\n"),
    ):
        store = copy(name)
        store.put_bytes(acceptance, payload)
        refusals[name] = outcome(partial(refresh.verify_refresh, job, store))
    store = copy("catalogue")
    document = json.loads(archive.get_bytes(manifest))
    store.put_bytes(manifest, modules.catalogue.canonical({**document, "family": "other"}))
    refusals["catalogue_changed"] = outcome(partial(refresh.verify_refresh, job, store))
    unaccepted = modules.LocalBlobStore(directory / "unaccepted")
    refusals["unaccepted"] = outcome(partial(refresh.verify_refresh, job, unaccepted))
    fresh = directory / "fresh"
    refusals["scratch_in_cache"] = outcome(
        partial(
            refresh.refresh,
            job,
            raw.RawResolver(directory / "cache"),
            modules.LocalBlobStore(fresh),
            directory / "cache" / "work",
        )
    )
    refusals["cache_in_scratch"] = outcome(
        partial(
            refresh.refresh,
            job,
            raw.RawResolver(directory / "outer" / "cache"),
            modules.LocalBlobStore(fresh),
            directory / "outer",
        )
    )
    refusals["raw_missing"] = outcome(
        partial(
            refresh.refresh,
            job,
            raw.RawResolver(directory / "no-cache"),
            modules.LocalBlobStore(fresh),
            directory / "work-2",
        )
    )
    refusals["raw_missing_left"] = [
        sorted(item.name for item in (directory / "work-2").glob("*")),
        modules.serving._listing(fresh) if fresh.exists() else None,
    ]
    with _changed_file(job.recipe, job.recipe.read_bytes() + b"\n"):
        refusals["recipe_changed_refresh"] = outcome(
            partial(
                refresh.refresh,
                job,
                raw.RawResolver(directory / "cache"),
                modules.LocalBlobStore(fresh),
                work,
            )
        )
        refusals["recipe_changed_verify"] = outcome(partial(refresh.verify_refresh, job, archive))
    with _changed_file(job.inventory_manifest, b"{}\n"):
        refusals["inventory_changed"] = outcome(partial(refresh.verify_refresh, job, archive))
    results["refusals"] = refusals
    return cast(dict[str, Any], _value(modules, results, scratch))


def refresh_command_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The research-refresh command: plan, apply, verify and reuse, and what it refuses."""
    directory = scratch / "command"
    _registry(modules, directory)
    job = _job(directory)
    cache, work, root = directory / "cache", directory / "work", directory / "archive"
    archive = ["--archive-backend", "local", "--archive-root", str(root)]
    options = ["--job", str(job), *archive, "--cache-root", str(cache)]
    run = partial(_command, modules, modules.refresh_cli.main, scratch=scratch)
    results: dict[str, Any] = {}
    with modules.gdp._command_line():
        results["plan"] = run(["plan", "--job", str(job)])
        results["apply"] = run(["apply", *options, "--work-root", str(work)])
        results["archive"] = modules.serving._listing(root)
        results["verify"] = run(["verify", *options])
        results["verify_r2_mirror"] = run(["verify", *options, "--raw-backend", "r2"])
        results["reapply"] = run(
            ["apply", *options, "--work-root", str(work), "--raw-backend", "r2"]
        )
        other = ["--job", str(job), "--cache-root", str(cache)]
        empty = ["--job", str(job), "--cache-root", str(directory / "empty-cache")]
        results["refusals"] = {
            "operation": run(["publish", "--job", str(job)]),
            "no_job": run(["plan"]),
            "abbreviated": run(["plan", "--jo", str(job)]),
            "backend": run(["verify", "--job", str(job), "--archive-backend", "s3"]),
            "no_backend": run(["verify", "--job", str(job)]),
            "no_work_root": run(["apply", *options]),
            "no_archive_root": run(["verify", *other, "--archive-backend", "local"]),
            "root_for_r2": run(
                ["verify", *other, "--archive-backend", "r2", "--archive-root", "a"]
            ),
            "raw_backend": run(["verify", *options, "--raw-backend", "local"]),
            "missing_archive": run(
                ["verify", *other, "--archive-backend", "local", "--archive-root", "missing"]
            ),
            "archive_in_cache": run(
                [
                    "verify",
                    *other,
                    "--archive-backend",
                    "local",
                    "--archive-root",
                    str(cache / "archive"),
                ]
            ),
            "work_in_cache": run(["apply", *options, "--work-root", str(cache / "work")]),
            "archive_in_work": run(
                [
                    "apply",
                    *other,
                    "--archive-backend",
                    "local",
                    "--archive-root",
                    str(work / "archive"),
                    "--work-root",
                    str(work),
                ]
            ),
            "r2_archive": run(["verify", *other, "--archive-backend", "r2"]),
            "r2_mirror": run(
                [
                    "apply",
                    *empty,
                    "--archive-backend",
                    "local",
                    "--archive-root",
                    str(directory / "fresh"),
                    "--work-root",
                    str(work),
                    "--raw-backend",
                    "r2",
                ]
            ),
            "offline_miss": run(
                [
                    "apply",
                    *empty,
                    "--archive-backend",
                    "local",
                    "--archive-root",
                    str(directory / "fresh"),
                    "--work-root",
                    str(work),
                ]
            ),
        }
        recipe = directory / "inputs" / "recipe.json"
        with _changed_file(recipe, recipe.read_bytes() + b"\n"):
            results["refusals"]["changed_plan"] = run(["plan", "--job", str(job)])
            results["refusals"]["changed_verify"] = run(["verify", *options])
    return results


def candidate_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """The checks ``candidate`` makes of a Parquet file against a definition, on small files."""
    adapters, gdp = modules.adapters, modules.gdp
    duckdb = importlib.import_module("duckdb")
    directory = scratch / "candidate"
    directory.mkdir()
    definition = modules.definitions.Definition(
        "example-model.region_year",
        "gold",
        "Example values by region and year.",
        (("region", "VARCHAR"), ("year", "INTEGER"), ("value", "DOUBLE")),
        ("region", "year"),
        "year",
        "region",
        ("example-model",),
    )
    by_year = dataclasses.replace(definition, grain=("year",))
    tables = {
        "valid": "('North', 2023, 1.5), ('North', 2024, NULL), ('South', 2024, -0.0)",
        "duplicate": "('North', 2023, 1.5), ('North', 2023, 2.5)",
        "null_grain": "('North', 2023, 1.5), (NULL, 2024, 2.5)",
        "infinite": "('North', 2023, '-inf'), ('South', 2023, '1.0')",
        "nan": "('North', 2023, 'nan')",
        "no_geography": "('North', 2023, 1.5), (NULL, 2024, 2.5)",
    }
    files: dict[str, tuple[Path, str, int]] = {}
    connection = duckdb.connect(":memory:")
    try:
        for name, values in tables.items():
            path = directory / f"{name}.parquet"
            query = (
                "SELECT region::VARCHAR AS region, year::INTEGER AS year, value::DOUBLE AS value "
                f"FROM (VALUES {values}) AS source(region, year, value)"
            )
            connection.execute(f"COPY ({query}) TO '{path.as_posix()}' (FORMAT parquet)")
            files[name] = (path, hashlib.sha256(path.read_bytes()).hexdigest(), values.count("("))
        path = directory / "types.parquet"
        connection.execute(
            "COPY (SELECT 'North' AS region, 2023 AS year, '1.5' AS value) "
            f"TO '{path.as_posix()}' (FORMAT parquet)"
        )
        files["types"] = (path, hashlib.sha256(path.read_bytes()).hexdigest(), 1)
    finally:
        connection.close()

    def check(name: str, against: Any = definition, sha: str | None = None, count: int = 0) -> Any:
        path, digest, rows = files[name]
        try:
            candidate = adapters.candidate(against, path, sha or digest, count or rows)
        except Exception as error:
            return gdp._neutral(f"{type(error).__name__}: {error}", scratch)
        return _value(modules, {"metadata": candidate.metadata, "path": candidate.path}, scratch)

    valid = files["valid"]
    return {
        "files": {name: [digest, rows] for name, (_, digest, rows) in files.items()},
        "valid": check("valid"),
        "valid_upper_sha": check("valid", sha=valid[1].upper()),
        "by_year": check("valid", by_year),
        "checksum": check("valid", sha="0" * 64),
        "rows": check("valid", count=4),
        "duplicate": check("duplicate"),
        "null_grain": check("null_grain"),
        "infinite": check("infinite"),
        "nan": check("nan"),
        "types": check("types"),
        "no_geography": check("no_geography", by_year),
        "missing": gdp._outcome(
            partial(adapters.candidate, definition, directory / "missing.parquet", valid[1], 3),
            scratch,
        ),
    }


def ons_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """``from_ons`` on a curated ONS vintage, and ``archive-ons`` previewing and publishing it."""
    ons, gdp, adapters = modules.ons, modules.gdp, modules.adapters
    directory = scratch / "ons"
    directory.mkdir()
    source = ons._source(directory, "first", ons.FIRST_CSV, "2026-11-30")
    store = modules.LocalBlobStore(directory / "objects")
    root = directory / "curated"
    ons._Clock.ticks = ons._Ids.calls = 0
    with (
        ons._patched(modules.handoff, datetime=ons._Clock, uuid4=ons._Ids.uuid4),
        ons._patched(modules.curation, datetime=ons._Clock, uuid4=ons._Ids.uuid4),
    ):
        ingested = modules.handoff.ingest_handoff(
            manifest_path=source.manifest,
            registry_root=source.root,
            store=store,
            receipt_dir=directory / "receipts",
        )
        modules.curation.curate_ons_pay(
            input_receipt=ingested.receipt_path, store=store, output_root=root
        )
    manifest, candidates = adapters.from_ons(root, source.commit, source.sha256)
    results: dict[str, Any] = {
        "manifest": manifest,
        "identity": hashlib.sha256(modules.catalogue.canonical(manifest)).hexdigest(),
        "tables_are_candidates": manifest["tables"] == [item.metadata for item in candidates],
        "paths": [item.path for item in candidates],
        "refusals": {
            "commit": gdp._outcome(
                partial(adapters.from_ons, root, "f" * 40, source.sha256), scratch
            ),
            "source": gdp._outcome(
                partial(adapters.from_ons, root, source.commit, "0" * 64), scratch
            ),
            "source_upper": gdp._outcome(
                partial(adapters.from_ons, root, source.commit, source.sha256.upper()), scratch
            ),
            "source_short": gdp._outcome(
                partial(adapters.from_ons, root, source.commit, source.sha256[:63]), scratch
            ),
        },
    }
    artifact = candidates[0].path
    with _changed_file(artifact, artifact.read_bytes()[:-1] + b"\x00"):
        results["refusals"]["artifact"] = gdp._outcome(
            partial(adapters.from_ons, root, source.commit, source.sha256), scratch
        )
    pins = ["--work-root", str(root), "--registry-commit", source.commit]
    pins += ["--source-sha256", source.sha256]
    archive = ["--backend", "local", "--archive-root", str(directory / "archive")]
    run = partial(_command, modules, modules.research_cli.main, scratch=scratch)
    with gdp._command_line():
        results["preview"] = run(["archive-ons", *pins])
        results["apply"] = run(["archive-ons", *pins, "--apply", *archive])
        results["reapply"] = run(["archive-ons", *pins, "--apply", *archive])
        results["archive"] = modules.serving._listing(directory / "archive")
        results["list"] = run(["list", *archive, "--cache-root", str(directory / "cache")])
        results["command_refusals"] = {
            "no_pins": run(["archive-ons", "--work-root", str(root)]),
            "offline_apply": run(["archive-ons", *pins, "--apply"]),
            "commit": run(["archive-ons", *pins[:2], "--registry-commit", "f" * 40, *pins[4:]]),
        }
    return cast(dict[str, Any], _value(modules, results, scratch))


def gdp_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """``from_gdp`` on P6-3's prepared deployment, and ``archive-gdp`` previewing and publishing
    it. Runs inside P6-3's ``_environment`` and ``_gold_rows``."""
    gdp, serving, adapters = modules.gdp, modules.serving, modules.adapters
    directory = scratch / "g"
    directory.mkdir()
    layout = serving._deployment(modules, directory)
    prepare = ["prepare", *layout.source, "--backend", "local"]
    with gdp._command_line(), serving._stages(modules, directory, "e"):
        prepared = gdp._run(partial(modules.deploy_cli.main, prepare, environ={}), directory)
    receipt = layout.work / "manifests" / Path(prepared["stdout"]["prepared_path"]).name
    vintage = prepared["stdout"]["vintage_sha256"]
    inputs = modules.deploy.Inputs(layout.sources, layout.handoffs, layout.work.resolve())
    with gdp._patched(modules.fetch, build_opener=gdp._no_network):
        manifest, candidates = adapters.from_gdp(inputs, receipt, vintage)
        results: dict[str, Any] = {
            "prepared": prepared["status"],
            "manifest": manifest,
            "identity": hashlib.sha256(modules.catalogue.canonical(manifest)).hexdigest(),
            "tables_are_candidates": manifest["tables"] == [item.metadata for item in candidates],
            "paths": [item.path for item in candidates],
            "refusals": {
                "vintage": gdp._outcome(
                    partial(adapters.from_gdp, inputs, receipt, "0" * 64), directory
                ),
                "receipt": gdp._outcome(
                    partial(adapters.from_gdp, inputs, directory / "missing.json", vintage),
                    directory,
                ),
            },
        }
        gold = sorted((layout.work / "gold").rglob("*.parquet"))[0]
        with _changed_file(gold, gold.read_bytes()[:-1] + b"\x00"):
            results["refusals"]["gold_changed"] = gdp._outcome(
                partial(adapters.from_gdp, inputs, receipt, vintage), directory
            )
        selection = ["--prepared-receipt", str(receipt), "--vintage-sha256", vintage]
        archive = ["--backend", "local", "--archive-root", str(directory / "archive")]
        run = partial(_command, modules, modules.research_cli.main, scratch=directory)
        with gdp._command_line():
            results["preview"] = _summary(run(["archive-gdp", *layout.source, *selection]))
            arguments = ["archive-gdp", *layout.source, *selection, "--apply", *archive]
            results["apply"] = _summary(run(arguments))
            results["reapply"] = _summary(run(arguments))
            results["archive"] = serving._listing(directory / "archive")
            results["command_refusals"] = {
                "no_receipt": run(["archive-gdp", *layout.source]),
                "vintage": run(
                    ["archive-gdp", *layout.source, *selection[:2], "--vintage-sha256", "0" * 64]
                ),
            }
    return cast(dict[str, Any], _value(modules, results, directory))


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own directory under ``scratch``."""
    scratch = scratch.resolve()
    results = {
        "definitions": definition_scenarios(modules, scratch),
        "job": job_scenarios(modules, scratch),
        "refresh": refresh_scenarios(modules, scratch),
        "refresh_command": refresh_command_scenarios(modules, scratch),
        "candidate": candidate_scenarios(modules, scratch),
        "ons": ons_scenarios(modules, scratch),
    }
    with modules.serving._environment(), modules.serving._gold_rows(modules):
        results["gdp"] = gdp_scenarios(modules, scratch)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "candidate": {
        "by_year": "ResearchDataError: Null or duplicated analytical natural grain.",
        "checksum": (
            "ResearchDataError: Source Parquet checksum differs from its verified receipt."
        ),
        "duplicate": "ResearchDataError: Null or duplicated analytical natural grain.",
        "files": {
            "duplicate": [
                "3560dd42ac07fd1efc696b372e24e8a7982dcdc8b9cf57b5722f3458ddbf2c59",
                2,
            ],
            "infinite": [
                "dca8057016c824f0a537bc979cf37afdd58e77f1534eaa5fca8523b7156f93f0",
                2,
            ],
            "nan": [
                "23a10badbaa01732dc30357e27e466b0eb2dca592c91869bba573a515a132aa5",
                1,
            ],
            "no_geography": [
                "37fdfd394a91be5f7d84d7c43b5f9d25fbcf4189c56292a6d105dc1f0f91a591",
                2,
            ],
            "null_grain": [
                "37fdfd394a91be5f7d84d7c43b5f9d25fbcf4189c56292a6d105dc1f0f91a591",
                2,
            ],
            "types": [
                "acc1bc6d895ae06172618b067b5f6eae7734793a0816af6488841d5c1dc108b7",
                1,
            ],
            "valid": [
                "29dafdcd4ff309ffc91952adf89813fe8b6ace4effcf4f40be545712ca8de885",
                3,
            ],
        },
        "infinite": "ResearchDataError: Analytical table contains nonfinite measurements.",
        "missing": "ResearchDataError: Expected a regular local artifact.",
        "nan": "ResearchDataError: Analytical table contains nonfinite measurements.",
        "no_geography": "ResearchDataError: Analytical table lacks grid dimensions.",
        "null_grain": "ResearchDataError: Null or duplicated analytical natural grain.",
        "rows": "ResearchDataError: Analytical table row count differs from receipt.",
        "types": "ResearchDataError: Unexpected analytical column names or types.",
        "valid": {
            "metadata": {
                "columns": [
                    {
                        "name": "region",
                        "type": "VARCHAR",
                        "unit": None,
                    },
                    {
                        "name": "year",
                        "type": "INTEGER",
                        "unit": "calendar_year",
                    },
                    {
                        "name": "value",
                        "type": "DOUBLE",
                        "unit": "see_unit_code",
                    },
                ],
                "dataset_id": "example-model.region_year",
                "first_year": 2023,
                "geographies": [
                    "North",
                    "South",
                ],
                "grain": [
                    "region",
                    "year",
                ],
                "last_year": 2024,
                "parquet_sha256": (
                    "29dafdcd4ff309ffc91952adf89813fe8b6ace4effcf4f40be545712ca8de885"
                ),
                "rows": 3,
                "size_bytes": 492,
            },
            "path": "<scratch>/candidate/valid.parquet",
        },
        "valid_upper_sha": "ResearchDataError: Expected a complete SHA-256.",
    },
    "definitions": {
        "command": [
            0,
            True,
            "",
        ],
        "ids": [
            "gdp-resilience.country_economy_year",
            "gdp-resilience.country_wealth_year",
            "gdp-resilience.eurostat_sector_year",
            "gdp-resilience.eurostat_concentration_year",
            "gdp-resilience.wdi_observations",
            "gdp-resilience.cwon_observations",
            "gdp-resilience.nama_10_a10",
            "gdp-resilience.nama_10_a10_e",
            "gdp-resilience.nama_10_a64",
            "gdp-resilience.nama_10_a64_e",
            "ons-pay.observations",
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
        ],
        "models": {
            "models": [
                {
                    "columns": [
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "nominal_gdp_usd",
                            "type": "DOUBLE",
                            "unit": "current_usd",
                        },
                        {
                            "name": "gdp_ppp_intl_dollars",
                            "type": "DOUBLE",
                            "unit": "current_international_dollar_ppp",
                        },
                        {
                            "name": "real_gdp_2015_usd",
                            "type": "DOUBLE",
                            "unit": "constant_2015_usd",
                        },
                        {
                            "name": "population",
                            "type": "DOUBLE",
                            "unit": "persons",
                        },
                        {
                            "name": "agriculture_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "industry_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "manufacturing_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "services_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "indicators_observed",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_explicit_null",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_absent",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "real_gdp_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "population_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nominal_gdp_per_capita_usd",
                            "type": "DOUBLE",
                            "unit": "current_usd_per_capita",
                        },
                        {
                            "name": "gdp_ppp_per_capita_intl_dollars",
                            "type": "DOUBLE",
                            "unit": "current_international_dollar_ppp_per_capita",
                        },
                        {
                            "name": "real_gdp_per_capita_2015_usd",
                            "type": "DOUBLE",
                            "unit": "constant_2015_usd_per_capita",
                        },
                        {
                            "name": "nonmanufacturing_industry_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "sector_sum_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "unallocated_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percentage_points_of_gdp",
                        },
                        {
                            "name": "hhi_three_broad_sectors",
                            "type": "DOUBLE",
                            "unit": "dimensionless",
                        },
                        {
                            "name": "hhi_four_sectors",
                            "type": "DOUBLE",
                            "unit": "dimensionless",
                        },
                        {
                            "name": "effective_three_sectors",
                            "type": "DOUBLE",
                            "unit": "effective_sector_count",
                        },
                        {
                            "name": "effective_four_sectors",
                            "type": "DOUBLE",
                            "unit": "effective_sector_count",
                        },
                        {
                            "name": "real_gdp_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "real_gdp_per_capita_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.country_economy_year",
                    "description": (
                        "GDP, population, real GDP per capita, growth, sector shares and "
                        "concentration"
                    ),
                    "geography_column": "country_iso3",
                    "grain": [
                        "country_iso3",
                        "year",
                    ],
                    "layer": "gold",
                    "model_version": 1,
                    "postgres_relation": "dpl_gdp_v1.country_economy_year",
                    "source_dataset_ids": [
                        "world-bank-wdi-gdp-resilience-2026-11-26",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "real_wealth_pc_chained_2019_usd",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "produced_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "human_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "renewable_natural_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "nonrenewable_natural_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "foreign_assets_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "foreign_liabilities_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "wealth_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicators_observed",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_explicit_null",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_absent",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "wealth_unit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "real_gdp_per_capita_2015_usd",
                            "type": "DOUBLE",
                            "unit": "constant_2015_usd_per_capita",
                        },
                        {
                            "name": "real_gdp_per_capita_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "real_wealth_per_capita_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "bulgaria_1996_baseline_flag",
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.country_wealth_year",
                    "description": (
                        "Real chained wealth per capita, capital components and GDP "
                        "growth comparison"
                    ),
                    "geography_column": "country_iso3",
                    "grain": [
                        "country_iso3",
                        "year",
                    ],
                    "layer": "gold",
                    "model_version": 1,
                    "postgres_relation": "dpl_gdp_v1.country_wealth_year",
                    "source_dataset_ids": [
                        "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                        "world-bank-wdi-gdp-resilience-2026-11-26",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_unit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_decimals",
                            "type": "INTEGER",
                            "unit": "decimal_places",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.cwon_observations",
                    "description": "World Bank comprehensive wealth indicators",
                    "geography_column": "country_iso3",
                    "grain": [
                        "indicator",
                        "country_iso3",
                        "year",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "level",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "expected_sectors",
                            "type": "INTEGER",
                            "unit": "count",
                        },
                        {
                            "name": "partition_rows",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "observed_sectors",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "reported_total_gva",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "observed_sector_sum",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "residual_pct_total",
                            "type": "DOUBLE",
                            "unit": "percentage_points_of_total_gva",
                        },
                        {
                            "name": "complete_partition",
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                        {
                            "name": "hhi",
                            "type": "DOUBLE",
                            "unit": "dimensionless",
                        },
                        {
                            "name": "effective_sectors",
                            "type": "DOUBLE",
                            "unit": "effective_sector_count",
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.eurostat_concentration_year",
                    "description": (
                        "European industry concentration HHI, effective sectors and "
                        "reconciliation residuals"
                    ),
                    "geography_column": "geo",
                    "grain": [
                        "level",
                        "geo",
                        "year",
                    ],
                    "layer": "gold",
                    "model_version": 1,
                    "postgres_relation": "dpl_gdp_v1.eurostat_concentration_year",
                    "source_dataset_ids": [
                        "eurostat-services-energy-time",
                        "eurostat-services-relative-prices",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "level",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "sector",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nominal_gva_million_eur",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "real_gva_clv2020_million_eur",
                            "type": "DOUBLE",
                            "unit": "chain_linked_2020_million_eur",
                        },
                        {
                            "name": "nominal_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "real_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nominal_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "real_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "total_nominal_gva_million_eur",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "partition_member",
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                        {
                            "name": "hours_thousand",
                            "type": "DOUBLE",
                            "unit": "thousand_hours",
                        },
                        {
                            "name": "hours_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "hours_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "gva_share_pct",
                            "type": "DOUBLE",
                            "unit": "percent_of_nominal_gva",
                        },
                        {
                            "name": "real_gva_per_hour_eur",
                            "type": "DOUBLE",
                            "unit": "chain_linked_2020_eur_per_hour",
                        },
                        {
                            "name": "real_gva_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "productivity_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.eurostat_sector_year",
                    "description": (
                        "European industry gross value added, hours worked, sector "
                        "shares and productivity"
                    ),
                    "geography_column": "geo",
                    "grain": [
                        "level",
                        "geo",
                        "sector",
                        "year",
                    ],
                    "layer": "gold",
                    "model_version": 1,
                    "postgres_relation": "dpl_gdp_v1.eurostat_sector_year",
                    "source_dataset_ids": [
                        "eurostat-services-energy-time",
                        "eurostat-services-relative-prices",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a10",
                    "description": "Eurostat A10 gross value added observations",
                    "geography_column": "geo",
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "eurostat-services-energy-time",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a10_e",
                    "description": "Eurostat A10 employment and hours",
                    "geography_column": "geo",
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "eurostat-services-energy-time",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a64",
                    "description": "Eurostat A64 industry national accounts",
                    "geography_column": "geo",
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "eurostat-services-relative-prices",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a64_e",
                    "description": "Eurostat A64 employment and hours",
                    "geography_column": "geo",
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "eurostat-services-relative-prices",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_unit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_decimals",
                            "type": "INTEGER",
                            "unit": "decimal_places",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.wdi_observations",
                    "description": "World Bank WDI GDP and population indicators",
                    "geography_column": "country_iso3",
                    "grain": [
                        "indicator",
                        "country_iso3",
                        "year",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "world-bank-wdi-gdp-resilience-2026-11-26",
                    ],
                    "state": "model_defined",
                    "year_column": "year",
                },
                {
                    "columns": [
                        {
                            "name": "geography",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "pay_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "areas_total",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "areas_with_pay",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "areas_without_pay",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "min_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "median_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "max_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "ons-pay.geography_year",
                    "description": (
                        "Unweighted distributions of area-level weekly pay by geography "
                        "type; not national pay"
                    ),
                    "geography_column": "geography",
                    "grain": [
                        "geography",
                        "pay_year",
                    ],
                    "layer": "gold",
                    "model_version": 1,
                    "postgres_relation": "public.ons_pay_geography_year",
                    "source_dataset_ids": [
                        "ons-gross-median-weekly-pay",
                    ],
                    "state": "model_defined",
                    "year_column": "pay_year",
                },
                {
                    "columns": [
                        {
                            "name": "area_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "area_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "reference_date",
                            "type": "DATE",
                            "unit": None,
                        },
                        {
                            "name": "pay_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "status_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "previous_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "previous_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "yoy_nominal_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "ons-pay.local_authority_yoy",
                    "description": (
                        "Local authority nominal weekly pay and adjacent-year percentage changes"
                    ),
                    "geography_column": "area_code",
                    "grain": [
                        "area_code",
                        "pay_year",
                    ],
                    "layer": "gold",
                    "model_version": 1,
                    "postgres_relation": "public.ons_pay_local_authority_yoy",
                    "source_dataset_ids": [
                        "ons-gross-median-weekly-pay",
                    ],
                    "state": "model_defined",
                    "year_column": "pay_year",
                },
                {
                    "columns": [
                        {
                            "name": "area_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "area_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geography",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "reference_date",
                            "type": "DATE",
                            "unit": None,
                        },
                        {
                            "name": "pay_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "lci_95_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "uci_95_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "status_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "notes",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "ons-pay.observations",
                    "description": (
                        "ONS nominal gross median weekly pay, confidence intervals and "
                        "suppression flags"
                    ),
                    "geography_column": "area_code",
                    "grain": [
                        "area_code",
                        "reference_date",
                    ],
                    "layer": "silver",
                    "model_version": 1,
                    "postgres_relation": None,
                    "source_dataset_ids": [
                        "ons-gross-median-weekly-pay",
                    ],
                    "state": "model_defined",
                    "year_column": "pay_year",
                },
            ],
        },
        "ons": "ons-gross-median-weekly-pay",
    },
    "gdp": {
        "apply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "catalog_sha256": (
                    "85d9080070877e19d195c96811cb6ecca79135190af8d06e19d183d3069a93b2"
                ),
                "catalogue_published": True,
                "files_published": 10,
                "files_reused": 0,
                "tables": [
                    10,
                    "c2dff8797bbe86d7b44cd78f6460537c1dbd70892ab5595bd778ca33f3439824",
                ],
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "archive": {
            "catalog/v1/85d9080070877e19d195c96811cb6ecca79135190af8d06e19d183d3069a93b2.json": (
                "85d9080070877e19d195c96811cb6ecca79135190af8d06e19d183d3069a93b2"
            ),
            "parquet/v1/11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69.parquet": (
                "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
            ),
            "parquet/v1/15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a.parquet": (
                "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
            ),
            "parquet/v1/1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8.parquet": (
                "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8"
            ),
            "parquet/v1/2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944.parquet": (
                "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944"
            ),
            "parquet/v1/44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5.parquet": (
                "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
            ),
            "parquet/v1/49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e.parquet": (
                "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e"
            ),
            "parquet/v1/9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da.parquet": (
                "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
            ),
            "parquet/v1/94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6.parquet": (
                "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6"
            ),
            "parquet/v1/a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7.parquet": (
                "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7"
            ),
            "parquet/v1/e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc.parquet": (
                "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc"
            ),
        },
        "command_refusals": {
            "no_receipt": {
                "status": 2,
                "stderr": (
                    "example-command: error: Select the exact GDP preparation "
                    "receipt, workspace and vintage."
                ),
                "stdout": "",
            },
            "vintage": {
                "status": 1,
                "stderr": (
                    "Research data operation failed; check exact pins, model and archive access."
                ),
                "stdout": "",
            },
        },
        "identity": "85d9080070877e19d195c96811cb6ecca79135190af8d06e19d183d3069a93b2",
        "manifest": {
            "family": "gdp-resilience",
            "schema_version": 1,
            "sources": [
                {
                    "citation": "Example publisher, eurostat-services-energy-time (2026)",
                    "dataset_id": "eurostat-services-energy-time",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "64eec02c699691e278c59422f229854dee16fe4d85389925feac539013df6015"
                    ),
                    "objects": [
                        {
                            "path": "datasets/eurostat-services-energy-time/raw/README.md",
                            "sha256": (
                                "df15fc45c9a3855bfa090eab9c58fedef9a4b761c240ee3a88bdb0859ff10edc"
                            ),
                        },
                        {
                            "path": "datasets/eurostat-services-energy-time/raw/companion-1.md",
                            "sha256": (
                                "0e84a3da36778b06cc2b6cb2fda5999cb6ff6f575b5a72edaba1232a74251fbe"
                            ),
                        },
                        {
                            "path": "datasets/eurostat-services-energy-time/raw/companion-2.md",
                            "sha256": (
                                "5869b89212715e275bfadf03b4742b4bfa651266b39090811faf5f3e9bef4f83"
                            ),
                        },
                        {
                            "path": "datasets/eurostat-services-energy-time/raw/companion-3.md",
                            "sha256": (
                                "a6d3846cb239d22f6a4a378ed8e2a7745e43cc6d1383171f235800008e3c420b"
                            ),
                        },
                        {
                            "path": "datasets/eurostat-services-energy-time/raw/companion-4.md",
                            "sha256": (
                                "3842f111e42209ee1e14502bd976be1c2370918d9e46b85acfc9e1279ae7e861"
                            ),
                        },
                        {
                            "path": "datasets/eurostat-services-energy-time/raw/nama_10_a10.json",
                            "sha256": (
                                "11dba8a14d5947c6fb5b4dd6469e174659cc3572e4f04e37233d5cc2cfa31e5f"
                            ),
                        },
                        {
                            "path": (
                                "datasets/eurostat-services-energy-time/raw/nama_10_a10_e.json"
                            ),
                            "sha256": (
                                "2184fb328f1960285e1d33e691be8745a982caf869cac9b73b30e945dc28baac"
                            ),
                        },
                    ],
                    "registry_commit": "2222222222222222222222222222222222222222",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-energy-time",
                    },
                },
                {
                    "citation": "Example publisher, eurostat-services-relative-prices (2026)",
                    "dataset_id": "eurostat-services-relative-prices",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "b46f04369f2ede837114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2"
                    ),
                    "objects": [
                        {
                            "path": (
                                "datasets/eurostat-services-relative-prices/raw/companion-1.md"
                            ),
                            "sha256": (
                                "0e84a3da36778b06cc2b6cb2fda5999cb6ff6f575b5a72edaba1232a74251fbe"
                            ),
                        },
                        {
                            "path": (
                                "datasets/eurostat-services-relative-prices/raw/companion-2.md"
                            ),
                            "sha256": (
                                "5869b89212715e275bfadf03b4742b4bfa651266b39090811faf5f3e9bef4f83"
                            ),
                        },
                        {
                            "path": (
                                "datasets/eurostat-services-relative-prices/raw/companion-3.md"
                            ),
                            "sha256": (
                                "bf7aa07e5e0c22bd9f3cc5caa0bfcafd438473bf3090e8102a2c777929fa6ec9"
                            ),
                        },
                        {
                            "path": (
                                "datasets/eurostat-services-relative-prices/raw/nama_10_a64.json"
                            ),
                            "sha256": (
                                "3669c30324fbfd34ec47632c6124de6848c804e8d9e08651028a7d7836ffa7f0"
                            ),
                        },
                        {
                            "path": (
                                "datasets/eurostat-services-relative-prices/raw/nama_10_a64_e.json"
                            ),
                            "sha256": (
                                "302b4a0e851f2a5a442d0435233e3d6dd177f578ed0ec55cb91aa8f489778a4b"
                            ),
                        },
                    ],
                    "registry_commit": "3333333333333333333333333333333333333333",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-26",
                        "snapshot": "2026-11-26",
                        "url": "https://example.org/eurostat-services-relative-prices",
                    },
                },
                {
                    "citation": (
                        "Example publisher, world-bank-cwon-2024-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "3007c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40"
                    ),
                    "objects": [
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.HCA.PC.metadata.json"
                            ),
                            "sha256": (
                                "a86b5398ff1d7359bc3cf76bae02b054b2d13a0f7acb6fd809c302d2c3efccf7"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.HCA.PC.page-1.json"
                            ),
                            "sha256": (
                                "883bc4a86ad8e72b6fd05c4c84a92a2af3d86d4d2b66f6668244e6a67955f244"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.HCA.PC.page-2.json"
                            ),
                            "sha256": (
                                "ac58b5b3b05cce9456edcbeb0d20e3bc7236e54a39d157a97fe4810253cffc4c"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NCA.SSOI.PC.metadata.json"
                            ),
                            "sha256": (
                                "9b76422e70c9d3b585e07509382216f7062fc8bebc9aa966e966dd7df00bc248"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NCA.SSOI.PC.page-1.json"
                            ),
                            "sha256": (
                                "c15740fa9b8ee9504a30eada3ac7b2580c08e7577a677c09e6ba83989d12f4bb"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NCA.TOTL.PC.metadata.json"
                            ),
                            "sha256": (
                                "2e969fd2e33d8f603084700c522e2c0b976ed8123876581913accc98ff3abb7f"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NCA.TOTL.PC.page-1.json"
                            ),
                            "sha256": (
                                "0a8081a45765330066eed1fcc699f97cb5bc1b781659779f74b8ea95a5bd6128"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NFA.PC.metadata.json"
                            ),
                            "sha256": (
                                "a715a75e0c8a5f5f7478b2915d7ba122b7189b206d9b9c210e9cd3bc8fae4832"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NFA.PC.page-1.json"
                            ),
                            "sha256": (
                                "bf94b92dc9b9970427b2472e5de145e6fcb50d37de7ada837e94a030be362d04"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NFL.PC.metadata.json"
                            ),
                            "sha256": (
                                "c02831797d860cca484d2dc7c68aa8b0027e6b01794984c6db23be90d237553c"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.NFL.PC.page-1.json"
                            ),
                            "sha256": (
                                "849891f7ab561ca15c8195a88bb63de5f9e556882aec1674d4e9199478bee083"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.PCA.PC.metadata.json"
                            ),
                            "sha256": (
                                "26cb40e9d3cbd9a154bb50ba8c85a483f4ec58b1e2561be0520d2df33a8f87f6"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.PCA.PC.page-1.json"
                            ),
                            "sha256": (
                                "a79a1b06ee42930c8313ceedd3aaa1f108f09f12e2a8a7661c0711bff70be034"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.TOW.PC.metadata.json"
                            ),
                            "sha256": (
                                "eb4ef87895530c9dd2dba1c029a70a515bdb592b5bf679c862d12fb1ebcf8e92"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/NW.TOW.PC.page-1.json"
                            ),
                            "sha256": (
                                "aea59381d1308c6870f8da2b48f2639e004aaab66d14ff183859d400410918b8"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-cwon-2024-gdp-resilience-2026-11-26/"
                                "raw/acquisition-manifest.json"
                            ),
                            "sha256": (
                                "ccd73d74027621a4ef65ddf4df4bcfa5d6d49405d90f4ff5ea47fc2c40873524"
                            ),
                        },
                    ],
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
                    "citation": (
                        "Example publisher, world-bank-wdi-gdp-resilience-2026-11-26 (2026)"
                    ),
                    "dataset_id": "world-bank-wdi-gdp-resilience-2026-11-26",
                    "license_name": "CC-BY-4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "manifest_sha256": (
                        "b8519c59caeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98"
                    ),
                    "objects": [
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".AGR.TOTL.ZS.metadata.json"
                            ),
                            "sha256": (
                                "01bfd530ef35c878444f88323f1df117db7a8919ca36c6cb36fbd052fb9a0c7f"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".AGR.TOTL.ZS.page-1.json"
                            ),
                            "sha256": (
                                "c0ddd72c193c4fd762a836f66370cae5925c0f0b2dcef5cd990e053ba830b2e3"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".AGR.TOTL.ZS.page-2.json"
                            ),
                            "sha256": (
                                "203514b5e012f19fc98028f586a0a6c5ca3f93f8f28687a8457a9b93765eb262"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".IND.MANF.ZS.metadata.json"
                            ),
                            "sha256": (
                                "632c74d40e42cbc64694a4707f16b01cba2eb9054a1f3418edcb82c083bfaf33"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".IND.MANF.ZS.page-1.json"
                            ),
                            "sha256": (
                                "a8d0ed8f93a886e8bfb6fd676857a9aed53d282ed294efa80b6efe767bf91f1a"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".IND.TOTL.ZS.metadata.json"
                            ),
                            "sha256": (
                                "85b0d86dbca1d1a68c5b853814a4dd195579e979dd21b15346f29aa12777658d"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".IND.TOTL.ZS.page-1.json"
                            ),
                            "sha256": (
                                "37f3c0ddd22552e27b9087f2a16d5435f8845dc1c8cde6b8bdb0b7fde653e4d9"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".SRV.TOTL.ZS.metadata.json"
                            ),
                            "sha256": (
                                "d0e91b20115eb099ec3db59f5262cb201a14094c9ff3cb54afaa26bd062d7257"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NV"
                                ".SRV.TOTL.ZS.page-1.json"
                            ),
                            "sha256": (
                                "9941acc7e79b846f9a10c7a34c4ad679f5cac6a47fa70ffcd2a8c343b4598833"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NY"
                                ".GDP.MKTP.CD.metadata.json"
                            ),
                            "sha256": (
                                "0b98c134740d74e81609e5c5659ec752cd3877f447262142994534623fb336be"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NY"
                                ".GDP.MKTP.CD.page-1.json"
                            ),
                            "sha256": (
                                "46437cf08b8f97f4cf18d712c9ea0eed4857ca7be3ad957f64080dcc4ab20ce5"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NY"
                                ".GDP.MKTP.KD.metadata.json"
                            ),
                            "sha256": (
                                "46595c3496f0d1b6e3e9a5d3ef8e0a8d78fb5dcc81f475bfc663089ea5dc358d"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NY"
                                ".GDP.MKTP.KD.page-1.json"
                            ),
                            "sha256": (
                                "9c63cb98a4f2a54daa33ff4626290cc43bae351114e28071424b16b4eea8d70b"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NY"
                                ".GDP.MKTP.PP.CD.metadata.json"
                            ),
                            "sha256": (
                                "f17f2a3dfde8c5824e856c340ec49476091f56e68c3a5143c7949a3d46d3aac2"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/NY"
                                ".GDP.MKTP.PP.CD.page-1.json"
                            ),
                            "sha256": (
                                "8d4f320c8ee51731a86cc90525d38dc0a8bf7fbaf135515f09f1a68a0ed0d94f"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/SP"
                                ".POP.TOTL.metadata.json"
                            ),
                            "sha256": (
                                "32d33f21afd9c30b53124e1b0a639c2171838d0f66c3b002e3b9a5df56ad1879"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/SP"
                                ".POP.TOTL.page-1.json"
                            ),
                            "sha256": (
                                "4e217c64e913690d3325825c56bbde97b723eb739e144913839eec1b449a2724"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/ac"
                                "quisition-manifest.json"
                            ),
                            "sha256": (
                                "2f64437ed5bb6067a58234697badffc3d8b870fb569946be86fc0f6541dd9096"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-1.md"
                            ),
                            "sha256": (
                                "0e84a3da36778b06cc2b6cb2fda5999cb6ff6f575b5a72edaba1232a74251fbe"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-2.md"
                            ),
                            "sha256": (
                                "5869b89212715e275bfadf03b4742b4bfa651266b39090811faf5f3e9bef4f83"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-3.md"
                            ),
                            "sha256": (
                                "a6d3846cb239d22f6a4a378ed8e2a7745e43cc6d1383171f235800008e3c420b"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-4.md"
                            ),
                            "sha256": (
                                "3842f111e42209ee1e14502bd976be1c2370918d9e46b85acfc9e1279ae7e861"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-5.md"
                            ),
                            "sha256": (
                                "3b6456dc459cfde335feba74cd98a53dd3107b4de77cf5edead5d85770aa9418"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-6.md"
                            ),
                            "sha256": (
                                "47a03d3b15f555af2192c5ec95aa8f9238310faf36f6e38dc7384dea29aa00c7"
                            ),
                        },
                        {
                            "path": (
                                "datasets/world-bank-wdi-gdp-resilience-2026-11-26/raw/co"
                                "mpanion-7.md"
                            ),
                            "sha256": (
                                "81fe08a78f585318583e0fcddae639618df6c52acf8d9e6457913cf6f7e850a9"
                            ),
                        },
                    ],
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
            "tables": [
                {
                    "columns": [
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "nominal_gdp_usd",
                            "type": "DOUBLE",
                            "unit": "current_usd",
                        },
                        {
                            "name": "gdp_ppp_intl_dollars",
                            "type": "DOUBLE",
                            "unit": "current_international_dollar_ppp",
                        },
                        {
                            "name": "real_gdp_2015_usd",
                            "type": "DOUBLE",
                            "unit": "constant_2015_usd",
                        },
                        {
                            "name": "population",
                            "type": "DOUBLE",
                            "unit": "persons",
                        },
                        {
                            "name": "agriculture_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "industry_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "manufacturing_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "services_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "indicators_observed",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_explicit_null",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_absent",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "real_gdp_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "population_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nominal_gdp_per_capita_usd",
                            "type": "DOUBLE",
                            "unit": "current_usd_per_capita",
                        },
                        {
                            "name": "gdp_ppp_per_capita_intl_dollars",
                            "type": "DOUBLE",
                            "unit": "current_international_dollar_ppp_per_capita",
                        },
                        {
                            "name": "real_gdp_per_capita_2015_usd",
                            "type": "DOUBLE",
                            "unit": "constant_2015_usd_per_capita",
                        },
                        {
                            "name": "nonmanufacturing_industry_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "sector_sum_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percent_gdp",
                        },
                        {
                            "name": "unallocated_pct_gdp",
                            "type": "DOUBLE",
                            "unit": "percentage_points_of_gdp",
                        },
                        {
                            "name": "hhi_three_broad_sectors",
                            "type": "DOUBLE",
                            "unit": "dimensionless",
                        },
                        {
                            "name": "hhi_four_sectors",
                            "type": "DOUBLE",
                            "unit": "dimensionless",
                        },
                        {
                            "name": "effective_three_sectors",
                            "type": "DOUBLE",
                            "unit": "effective_sector_count",
                        },
                        {
                            "name": "effective_four_sectors",
                            "type": "DOUBLE",
                            "unit": "effective_sector_count",
                        },
                        {
                            "name": "real_gdp_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "real_gdp_per_capita_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.country_economy_year",
                    "first_year": 1995,
                    "geographies": [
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
                    "grain": [
                        "country_iso3",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "15565f68cc65296e06859f3123c174c6e871f6569d78bf98ea1fad8a63b64d1a"
                    ),
                    "rows": 1023,
                    "size_bytes": 8939,
                },
                {
                    "columns": [
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "real_wealth_pc_chained_2019_usd",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "produced_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "human_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "renewable_natural_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "nonrenewable_natural_capital_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "foreign_assets_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "foreign_liabilities_pc",
                            "type": "DOUBLE",
                            "unit": "real_chained_2019_usd_per_capita",
                        },
                        {
                            "name": "wealth_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicators_observed",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_explicit_null",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "indicators_absent",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "wealth_unit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "real_gdp_per_capita_2015_usd",
                            "type": "DOUBLE",
                            "unit": "constant_2015_usd_per_capita",
                        },
                        {
                            "name": "real_gdp_per_capita_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "real_wealth_per_capita_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "bulgaria_1996_baseline_flag",
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.country_wealth_year",
                    "first_year": 1995,
                    "geographies": [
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
                    "grain": [
                        "country_iso3",
                        "year",
                    ],
                    "last_year": 2020,
                    "parquet_sha256": (
                        "44c350068601221aa40dd1a2c05abdcc3382a0ea1fdb0f6493a749f16b645ed5"
                    ),
                    "rows": 858,
                    "size_bytes": 5838,
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_unit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_decimals",
                            "type": "INTEGER",
                            "unit": "decimal_places",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.cwon_observations",
                    "first_year": 1995,
                    "geographies": [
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
                    "grain": [
                        "indicator",
                        "country_iso3",
                        "year",
                    ],
                    "last_year": 2020,
                    "parquet_sha256": (
                        "2b2494e10af9fb0a17ceaa0cacadd768676beef017ad7306a44a19ad20e05944"
                    ),
                    "rows": 6006,
                    "size_bytes": 6515,
                },
                {
                    "columns": [
                        {
                            "name": "level",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "expected_sectors",
                            "type": "INTEGER",
                            "unit": "count",
                        },
                        {
                            "name": "partition_rows",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "observed_sectors",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "reported_total_gva",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "observed_sector_sum",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "residual_pct_total",
                            "type": "DOUBLE",
                            "unit": "percentage_points_of_total_gva",
                        },
                        {
                            "name": "complete_partition",
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                        {
                            "name": "hhi",
                            "type": "DOUBLE",
                            "unit": "dimensionless",
                        },
                        {
                            "name": "effective_sectors",
                            "type": "DOUBLE",
                            "unit": "effective_sector_count",
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.eurostat_concentration_year",
                    "first_year": 2023,
                    "geographies": [
                        "EU27_2020",
                        "PT",
                    ],
                    "grain": [
                        "level",
                        "geo",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "9319decb2c2fbe2ca2d117891e028bef316aa6c3f0c0b3f179fb5286a325f2da"
                    ),
                    "rows": 10,
                    "size_bytes": 2931,
                },
                {
                    "columns": [
                        {
                            "name": "level",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "sector",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nominal_gva_million_eur",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "real_gva_clv2020_million_eur",
                            "type": "DOUBLE",
                            "unit": "chain_linked_2020_million_eur",
                        },
                        {
                            "name": "nominal_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "real_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nominal_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "real_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "total_nominal_gva_million_eur",
                            "type": "DOUBLE",
                            "unit": "current_million_eur",
                        },
                        {
                            "name": "partition_member",
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                        {
                            "name": "hours_thousand",
                            "type": "DOUBLE",
                            "unit": "thousand_hours",
                        },
                        {
                            "name": "hours_presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "hours_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "gva_share_pct",
                            "type": "DOUBLE",
                            "unit": "percent_of_nominal_gva",
                        },
                        {
                            "name": "real_gva_per_hour_eur",
                            "type": "DOUBLE",
                            "unit": "chain_linked_2020_eur_per_hour",
                        },
                        {
                            "name": "real_gva_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "productivity_yoy_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "vintage_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "gdp-resilience.eurostat_sector_year",
                    "first_year": 2023,
                    "geographies": [
                        "EU27_2020",
                        "PT",
                    ],
                    "grain": [
                        "level",
                        "geo",
                        "sector",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "11ee51e66112bb87fe21d61156bdc1b43dfdd4b9c5a4667c1f8aa4ec98d8df69"
                    ),
                    "rows": 168,
                    "size_bytes": 6493,
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a10",
                    "first_year": 2023,
                    "geographies": [
                        "EU27_2020",
                        "NO",
                        "PT",
                    ],
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "e62953b56c32976898a10a4dba711684211fbcaeeebef689f082b378e7fc5bcc"
                    ),
                    "rows": 216,
                    "size_bytes": 5170,
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a10_e",
                    "first_year": 2023,
                    "geographies": [
                        "EU27_2020",
                        "PT",
                    ],
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "last_year": 2024,
                    "parquet_sha256": (
                        "94d2ad53f7ae944d49fa6854df02174f4a95b23e1235dd4d07e31a768dca35d6"
                    ),
                    "rows": 48,
                    "size_bytes": 4452,
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a64",
                    "first_year": 2024,
                    "geographies": [
                        "EU27_2020",
                        "PT",
                    ],
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "49c6284b2b60c0f333e1a4d384824b54f29f0c16ac80a4c025d1b33c39d0971e"
                    ),
                    "rows": 200,
                    "size_bytes": 4951,
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_table",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "frequency",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "na_item",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "nace_r2",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geo",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.nama_10_a64_e",
                    "first_year": 2024,
                    "geographies": [
                        "PT",
                    ],
                    "grain": [
                        "frequency",
                        "unit_code",
                        "na_item",
                        "nace_r2",
                        "geo",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "a38cc53ce8946fe1b6f3d73cf3fc1dbc78473c8225726f7a1506961f07e6d4f7"
                    ),
                    "rows": 50,
                    "size_bytes": 4303,
                },
                {
                    "columns": [
                        {
                            "name": "dataset_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_id",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "indicator_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "country_iso3",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "unit_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_unit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "status_flag",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_decimals",
                            "type": "INTEGER",
                            "unit": "decimal_places",
                        },
                        {
                            "name": "presence",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "value",
                            "type": "DOUBLE",
                            "unit": "see_unit_code",
                        },
                        {
                            "name": "source_path",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_position",
                            "type": "BIGINT",
                            "unit": "zero_based_index",
                        },
                    ],
                    "dataset_id": "gdp-resilience.wdi_observations",
                    "first_year": 1995,
                    "geographies": [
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
                    "grain": [
                        "indicator",
                        "country_iso3",
                        "year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "1b94630a199c08c3ffd6eef7fdb722e90102c38e9cdcc594cc809f25e20664f8"
                    ),
                    "rows": 8184,
                    "size_bytes": 7119,
                },
            ],
            "vintage_sha256": "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55",
        },
        "paths": [
            (
                "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                "a3131b75ac62c34b11c3d8f998862771d55/country_economy_year.parquet"
            ),
            (
                "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                "a3131b75ac62c34b11c3d8f998862771d55/country_wealth_year.parquet"
            ),
            (
                "<scratch>/w/silver/gdp-resilience/v1/world-bank-cwon-2024-gdp-re"
                "silience-2026-11-26/1111111111111111111111111111111111111111/300"
                "7c97cc90560c7b6c92249fcab0eac2d84f90fd56a8a71dd57c05099e79f40/cw"
                "on_observations.parquet"
            ),
            (
                "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                "a3131b75ac62c34b11c3d8f998862771d55/eurostat_concentration_year."
                "parquet"
            ),
            (
                "<scratch>/w/gold/gdp-resilience/v1/84b5b274136c12678473144fcea4f"
                "a3131b75ac62c34b11c3d8f998862771d55/eurostat_sector_year.parquet"
            ),
            (
                "<scratch>/w/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                "me/2222222222222222222222222222222222222222/64eec02c699691e278c5"
                "9422f229854dee16fe4d85389925feac539013df6015/nama_10_a10.parquet"
            ),
            (
                "<scratch>/w/silver/gdp-resilience/v1/eurostat-services-energy-ti"
                "me/2222222222222222222222222222222222222222/64eec02c699691e278c5"
                "9422f229854dee16fe4d85389925feac539013df6015/nama_10_a10_e.parquet"
            ),
            (
                "<scratch>/w/silver/gdp-resilience/v1/eurostat-services-relative-"
                "prices/3333333333333333333333333333333333333333/b46f04369f2ede83"
                "7114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2/nama_10_a64.parquet"
            ),
            (
                "<scratch>/w/silver/gdp-resilience/v1/eurostat-services-relative-"
                "prices/3333333333333333333333333333333333333333/b46f04369f2ede83"
                "7114155e12cfa4e00ebfe6509becfde315dd8eda1617bdf2/nama_10_a64_e.parquet"
            ),
            (
                "<scratch>/w/silver/gdp-resilience/v1/world-bank-wdi-gdp-resilien"
                "ce-2026-11-26/1111111111111111111111111111111111111111/b8519c59c"
                "aeb30c7924ec1a619fda81c70fb002a3d467bf0a09470fbf27f9b98/wdi_obse"
                "rvations.parquet"
            ),
        ],
        "prepared": 0,
        "preview": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "catalog_sha256": (
                    "85d9080070877e19d195c96811cb6ecca79135190af8d06e19d183d3069a93b2"
                ),
                "operation": "archive_plan",
                "tables": [
                    10,
                    "c2dff8797bbe86d7b44cd78f6460537c1dbd70892ab5595bd778ca33f3439824",
                ],
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
                "writes": False,
            },
        },
        "reapply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "catalog_sha256": (
                    "85d9080070877e19d195c96811cb6ecca79135190af8d06e19d183d3069a93b2"
                ),
                "catalogue_published": False,
                "files_published": 0,
                "files_reused": 10,
                "tables": [
                    10,
                    "c2dff8797bbe86d7b44cd78f6460537c1dbd70892ab5595bd778ca33f3439824",
                ],
                "vintage_sha256": (
                    "84b5b274136c12678473144fcea4fa3131b75ac62c34b11c3d8f998862771d55"
                ),
            },
        },
        "refusals": {
            "gold_changed": "PublicationError: Gold artifact checksum differs from receipt.",
            "receipt": (
                "DeploymentError: Select preparation evidence in the explicit workspace manifests."
            ),
            "vintage": "DeploymentError: Preparation differs from the explicit input selection.",
        },
        "tables_are_candidates": True,
    },
    "job": {
        "canonical": [
            "1cebde6352a197e2c152810e75257267f85e4eac44cb93fc6fdba098cf372dad",
            "refresh/v1/1cebde6352a197e2c152810e75257267f85e4eac44cb93fc6fdba098cf372dad.json",
            True,
        ],
        "describe": {
            "inventory_sha256": "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9",
            "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
            "recipe_sha256": "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879",
            "registry_catalog_sha256": (
                "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
            ),
            "registry_commit": "4444444444444444444444444444444444444444",
            "selected_bytes": 191,
            "selected_objects": 3,
            "tables": [
                "example-prices.regional_price",
                "example-population.annual",
            ],
        },
        "inputs": {
            "catalog.json": "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78",
            "inventory.json": "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9",
            "nullable-grain.recipe.json": (
                "f276bc2e2903247c0bbd26c1c19bed696f23a41a3f61e280f42800d96e5c1970"
            ),
            "recipe.json": "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879",
            "restricted.recipe.json": (
                "9ab4f42aa11715bbc1e4d48dc79eb7723b23865b12740ee9193fb5a53a21f65f"
            ),
        },
        "job": (
            "{\n"
            '  "schema_version": 1,\n'
            '  "registry_commit": "4444444444444444444444444444444444444444",\n'
            '  "inventory": {\n'
            '    "path": "inputs/inventory.json",\n'
            '    "sha256": "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a7'
            '2b74deb195da6f9"\n'
            "  },\n"
            '  "catalog": {\n'
            '    "path": "inputs/catalog.json",\n'
            '    "sha256": "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d'
            '9ca18986d65fd78"\n'
            "  },\n"
            '  "recipe": {\n'
            '    "path": "inputs/recipe.json",\n'
            '    "sha256": "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830'
            '482962bc2a80879"\n'
            "  }\n"
            "}\n"
        ),
        "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
        "key": "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json",
        "paths": [
            "<scratch>/job/inputs/inventory.json",
            "<scratch>/job/inputs/catalog.json",
            "<scratch>/job/inputs/recipe.json",
        ],
        "plan": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "planned",
                "tables": [
                    "example-prices.regional_price",
                    "example-population.annual",
                ],
                "writes": False,
            },
        },
        "plan_canonical": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "1cebde6352a197e2c152810e75257267f85e4eac44cb93fc6fdba098cf372dad",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "planned",
                "tables": [
                    "example-prices.regional_price",
                    "example-population.annual",
                ],
                "writes": False,
            },
        },
        "plan_refused": {
            "status": 1,
            "stderr": (
                "Research refresh failed; inspect reviewed inputs, archive and mirror access."
            ),
            "stdout": "",
        },
        "refusals": {
            "catalogue_digest": (
                "ResearchDataError: Refresh input differs from its reviewed digest."
            ),
            "commit_type": "ResearchDataError: Invalid research refresh job.",
            "digest": "ResearchDataError: Refresh input differs from its reviewed digest.",
            "digest_type": "ResearchDataError: Expected a complete SHA-256.",
            "digest_upper": "ResearchDataError: Expected a complete SHA-256.",
            "extra_field": "ResearchDataError: Invalid research refresh job.",
            "input_field": "ResearchDataError: Expected a pinned refresh input document.",
            "input_not_an_object": "ResearchDataError: Expected a research refresh JSON object.",
            "input_path_type": "ResearchDataError: Expected a pinned refresh input document.",
            "no_recipe": "ResearchDataError: Invalid research refresh job.",
            "not_an_object": "ResearchDataError: Expected a research refresh JSON object.",
            "nullable_grain": "CurationError: Grain must select unique nonnullable columns.",
            "other_commit": "RawDataError: Mirror inventory commit or key format does not match.",
            "path_absolute": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "path_backslash": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "path_directory": "ResearchDataError: Expected a regular local artifact.",
            "path_dot": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "path_drive": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "path_empty_part": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "path_missing": "ResearchDataError: Expected a regular local artifact.",
            "path_parent": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "path_trailing_slash": "ResearchDataError: Refresh inputs must be job-relative paths.",
            "restricted": "ResearchDataError: Generic source is not approved for redistribution.",
            "short_commit": "RawDataError: Select an independently trusted full registry commit.",
            "version_2": "ResearchDataError: Invalid research refresh job.",
            "version_true": "ResearchDataError: Invalid research refresh job.",
        },
    },
    "ons": {
        "apply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "catalog_sha256": (
                    "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                ),
                "catalogue_published": True,
                "files_published": 3,
                "files_reused": 0,
                "tables": [
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "areas_total",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_with_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_without_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "min_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "median_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "max_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.geography_year",
                        "description": (
                            "Unweighted distributions of area-level weekly pay by "
                            "geography type; not national pay"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "Local Authority District",
                            "Region",
                        ],
                        "geography_column": "geography",
                        "grain": [
                            "geography",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c"
                        ),
                        "postgres_relation": "public.ons_pay_geography_year",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 5,
                        "size_bytes": 2427,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "previous_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "previous_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "yoy_nominal_pct",
                                "type": "DOUBLE",
                                "unit": "percent_change",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.local_authority_yoy",
                        "description": (
                            "Local authority nominal weekly pay and adjacent-year "
                            "percentage changes"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83"
                        ),
                        "postgres_relation": "public.ons_pay_local_authority_yoy",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 6,
                        "size_bytes": 2601,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "lci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "uci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "notes",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.observations",
                        "description": (
                            "ONS nominal gross median weekly pay, confidence intervals "
                            "and suppression flags"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                            "R001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "reference_date",
                        ],
                        "last_year": 2025,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0"
                        ),
                        "postgres_relation": None,
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 7,
                        "size_bytes": 2658,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                ],
                "vintage_sha256": (
                    "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                ),
            },
        },
        "archive": {
            "catalog/v1/3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60.json": (
                "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
            ),
            "parquet/v1/0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0.parquet": (
                "0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0"
            ),
            "parquet/v1/13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c.parquet": (
                "13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c"
            ),
            "parquet/v1/34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83.parquet": (
                "34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83"
            ),
        },
        "command_refusals": {
            "commit": {
                "status": 1,
                "stderr": (
                    "Research data operation failed; check exact pins, model and archive access."
                ),
                "stdout": "",
            },
            "no_pins": {
                "status": 2,
                "stderr": (
                    "example-command: error: Select the exact ONS curation root and "
                    "registry/source pins."
                ),
                "stdout": "",
            },
            "offline_apply": {
                "status": 1,
                "stderr": (
                    "Research data operation failed; check exact pins, model and archive access."
                ),
                "stdout": "",
            },
        },
        "identity": "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60",
        "list": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "datasets": [
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "areas_total",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_with_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_without_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "min_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "median_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "max_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.geography_year",
                        "description": (
                            "Unweighted distributions of area-level weekly pay by "
                            "geography type; not national pay"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "Local Authority District",
                            "Region",
                        ],
                        "geography_column": "geography",
                        "grain": [
                            "geography",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c"
                        ),
                        "postgres_relation": "public.ons_pay_geography_year",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 5,
                        "size_bytes": 2427,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "previous_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "previous_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "yoy_nominal_pct",
                                "type": "DOUBLE",
                                "unit": "percent_change",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.local_authority_yoy",
                        "description": (
                            "Local authority nominal weekly pay and adjacent-year "
                            "percentage changes"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83"
                        ),
                        "postgres_relation": "public.ons_pay_local_authority_yoy",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 6,
                        "size_bytes": 2601,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "lci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "uci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "notes",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.observations",
                        "description": (
                            "ONS nominal gross median weekly pay, confidence intervals "
                            "and suppression flags"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                            "R001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "reference_date",
                        ],
                        "last_year": 2025,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0"
                        ),
                        "postgres_relation": None,
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 7,
                        "size_bytes": 2658,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                ],
            },
        },
        "manifest": {
            "family": "ons-pay",
            "schema_version": 1,
            "sources": [
                {
                    "citation": "Example publisher, Example weekly pay (2026)",
                    "dataset_id": "ons-gross-median-weekly-pay",
                    "license_name": "CC0-1.0",
                    "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
                    "manifest_sha256": (
                        "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c4aae947a5b09"
                    ),
                    "objects": [
                        {
                            "path": (
                                "datasets/ons-gross-median-weekly-pay/raw/gross-median-we"
                                "ekly-pay.csv"
                            ),
                            "sha256": (
                                "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"
                            ),
                        },
                    ],
                    "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                    "source": {
                        "publisher": "Example publisher",
                        "retrieved_at": "2026-11-30",
                        "snapshot": "example-first",
                        "url": "https://example.org/weekly-pay",
                    },
                },
            ],
            "sql_sha256": {},
            "tables": [
                {
                    "columns": [
                        {
                            "name": "geography",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "pay_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "areas_total",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "areas_with_pay",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "areas_without_pay",
                            "type": "BIGINT",
                            "unit": "count",
                        },
                        {
                            "name": "min_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "median_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "max_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "ons-pay.geography_year",
                    "first_year": 2022,
                    "geographies": [
                        "Local Authority District",
                        "Region",
                    ],
                    "grain": [
                        "geography",
                        "pay_year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c"
                    ),
                    "rows": 5,
                    "size_bytes": 2427,
                },
                {
                    "columns": [
                        {
                            "name": "area_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "area_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "reference_date",
                            "type": "DATE",
                            "unit": None,
                        },
                        {
                            "name": "pay_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "status_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "previous_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "previous_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "yoy_nominal_pct",
                            "type": "DOUBLE",
                            "unit": "percent_change",
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "ons-pay.local_authority_yoy",
                    "first_year": 2022,
                    "geographies": [
                        "A001",
                        "B001",
                    ],
                    "grain": [
                        "area_code",
                        "pay_year",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83"
                    ),
                    "rows": 6,
                    "size_bytes": 2601,
                },
                {
                    "columns": [
                        {
                            "name": "area_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "area_name",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "geography",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "reference_date",
                            "type": "DATE",
                            "unit": None,
                        },
                        {
                            "name": "pay_year",
                            "type": "INTEGER",
                            "unit": "calendar_year",
                        },
                        {
                            "name": "weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "lci_95_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "uci_95_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "status_code",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "notes",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "source_sha256",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "registry_commit",
                            "type": "VARCHAR",
                            "unit": None,
                        },
                    ],
                    "dataset_id": "ons-pay.observations",
                    "first_year": 2022,
                    "geographies": [
                        "A001",
                        "B001",
                        "R001",
                    ],
                    "grain": [
                        "area_code",
                        "reference_date",
                    ],
                    "last_year": 2025,
                    "parquet_sha256": (
                        "0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0"
                    ),
                    "rows": 7,
                    "size_bytes": 2658,
                },
            ],
            "vintage_sha256": "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621",
        },
        "paths": [
            (
                "<scratch>/ons/curated/gold/ons-gross-median-weekly-pay/v1/bb0eda"
                "a08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad5705520"
                "95c2e9dccd1b29bf00009e107a957df90fc/geography_year.parquet"
            ),
            (
                "<scratch>/ons/curated/gold/ons-gross-median-weekly-pay/v1/bb0eda"
                "a08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad5705520"
                "95c2e9dccd1b29bf00009e107a957df90fc/local_authority_yoy.parquet"
            ),
            (
                "<scratch>/ons/curated/silver/ons-gross-median-weekly-pay/v1/bb0e"
                "daa08c9f7569c721c5b36cfd79fa8520ef4b/2cf9f4fb825bc24a57d9ad57055"
                "2095c2e9dccd1b29bf00009e107a957df90fc/observations.parquet"
            ),
        ],
        "preview": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "catalog_sha256": (
                    "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                ),
                "operation": "archive_plan",
                "tables": [
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "areas_total",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_with_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_without_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "min_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "median_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "max_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.geography_year",
                        "description": (
                            "Unweighted distributions of area-level weekly pay by "
                            "geography type; not national pay"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "Local Authority District",
                            "Region",
                        ],
                        "geography_column": "geography",
                        "grain": [
                            "geography",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c"
                        ),
                        "postgres_relation": "public.ons_pay_geography_year",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 5,
                        "size_bytes": 2427,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "previous_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "previous_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "yoy_nominal_pct",
                                "type": "DOUBLE",
                                "unit": "percent_change",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.local_authority_yoy",
                        "description": (
                            "Local authority nominal weekly pay and adjacent-year "
                            "percentage changes"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83"
                        ),
                        "postgres_relation": "public.ons_pay_local_authority_yoy",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 6,
                        "size_bytes": 2601,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "lci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "uci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "notes",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.observations",
                        "description": (
                            "ONS nominal gross median weekly pay, confidence intervals "
                            "and suppression flags"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                            "R001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "reference_date",
                        ],
                        "last_year": 2025,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0"
                        ),
                        "postgres_relation": None,
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 7,
                        "size_bytes": 2658,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                ],
                "vintage_sha256": (
                    "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                ),
                "writes": False,
            },
        },
        "reapply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "catalog_sha256": (
                    "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                ),
                "catalogue_published": False,
                "files_published": 0,
                "files_reused": 3,
                "tables": [
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "areas_total",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_with_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "areas_without_pay",
                                "type": "BIGINT",
                                "unit": "count",
                            },
                            {
                                "name": "min_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "median_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "max_area_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.geography_year",
                        "description": (
                            "Unweighted distributions of area-level weekly pay by "
                            "geography type; not national pay"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "Local Authority District",
                            "Region",
                        ],
                        "geography_column": "geography",
                        "grain": [
                            "geography",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "13f2172abcceaa9a119ab375218afcf4b736e4def4f5a6e4de9e1a819f5cdd9c"
                        ),
                        "postgres_relation": "public.ons_pay_geography_year",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 5,
                        "size_bytes": 2427,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "previous_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "previous_weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "yoy_nominal_pct",
                                "type": "DOUBLE",
                                "unit": "percent_change",
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.local_authority_yoy",
                        "description": (
                            "Local authority nominal weekly pay and adjacent-year "
                            "percentage changes"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "pay_year",
                        ],
                        "last_year": 2025,
                        "layer": "gold",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "34f0a2bc689e3d276d6c9e9aa742395db3395a553c6db1b11ad14807d5f56f83"
                        ),
                        "postgres_relation": "public.ons_pay_local_authority_yoy",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 6,
                        "size_bytes": 2601,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                    {
                        "catalog_sha256": (
                            "3ad05195cfddd5ef87df696bc8ff84d258830b7a30174a11d7db0742b5413d60"
                        ),
                        "columns": [
                            {
                                "name": "area_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "area_name",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "geography",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "reference_date",
                                "type": "DATE",
                                "unit": None,
                            },
                            {
                                "name": "pay_year",
                                "type": "INTEGER",
                                "unit": "calendar_year",
                            },
                            {
                                "name": "weekly_pay_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "lci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "uci_95_gbp",
                                "type": "DOUBLE",
                                "unit": "nominal_gbp_per_week",
                            },
                            {
                                "name": "status_code",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "notes",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "source_sha256",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "registry_commit",
                                "type": "VARCHAR",
                                "unit": None,
                            },
                        ],
                        "dataset_id": "ons-pay.observations",
                        "description": (
                            "ONS nominal gross median weekly pay, confidence intervals "
                            "and suppression flags"
                        ),
                        "first_year": 2022,
                        "geographies": [
                            "A001",
                            "B001",
                            "R001",
                        ],
                        "geography_column": "area_code",
                        "grain": [
                            "area_code",
                            "reference_date",
                        ],
                        "last_year": 2025,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "0a97bd45b64b915a4b651d8c6867760b69a39d27416d032ac7173c374aa486c0"
                        ),
                        "postgres_relation": None,
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 7,
                        "size_bytes": 2658,
                        "sources": [
                            {
                                "citation": "Example publisher, Example weekly pay (2026)",
                                "dataset_id": "ons-gross-median-weekly-pay",
                                "license_name": "CC0-1.0",
                                "license_url": (
                                    "https://creativecommons.org/publicdomain/zero/1.0/"
                                ),
                                "manifest_sha256": (
                                    "486133e98a16fa0c9f7f8d8f80951494a568e17c79eaaa5b5c0c"
                                    "4aae947a5b09"
                                ),
                                "objects": [
                                    {
                                        "path": (
                                            "datasets/ons-gross-median-weekly-pay/raw/gro"
                                            "ss-median-weekly-pay.csv"
                                        ),
                                        "sha256": (
                                            "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29b"
                                            "f00009e107a957df90fc"
                                        ),
                                    },
                                ],
                                "registry_commit": "bb0edaa08c9f7569c721c5b36cfd79fa8520ef4b",
                                "source": {
                                    "publisher": "Example publisher",
                                    "retrieved_at": "2026-11-30",
                                    "snapshot": "example-first",
                                    "url": "https://example.org/weekly-pay",
                                },
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                        ),
                        "year_column": "pay_year",
                    },
                ],
                "vintage_sha256": (
                    "60d1a27cbf221b8f87e0dd9e8d28f7a7a663c01ef3050fabe28ce5bc7429b621"
                ),
            },
        },
        "refusals": {
            "artifact": "CatalogError: curated Parquet no longer matches its receipt SHA-256",
            "commit": "VintageNotFound: the requested pinned ONS pay vintage was not curated",
            "source": "VintageNotFound: the requested pinned ONS pay vintage was not curated",
            "source_short": "ResearchDataError: Expected a complete SHA-256.",
            "source_upper": "ResearchDataError: Expected a complete SHA-256.",
        },
        "tables_are_candidates": True,
    },
    "refresh": {
        "archive": {
            "catalog/v2/f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a.json": (
                "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
            ),
            "parquet/v1/425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14.parquet": (
                "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
            ),
            "parquet/v1/a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b.parquet": (
                "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
            ),
            "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json": (
                "d23a884a1770144a3d6a22074a89fca604de10a41ca94bd2f97df68328a951d3"
            ),
        },
        "documents": {
            "catalog/v2/f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a.json": {
                "catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "engine_version": "v2.0.1",
                "family": "generic-silver",
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry": {
                    "commit": "4444444444444444444444444444444444444444",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 2,
                "sources": [
                    {
                        "dataset_id": "example-population",
                        "description": "Example population, synthetic values",
                        "license_name": "CC BY 4.0",
                        "license_url": "https://creativecommons.org/licenses/by/4.0/",
                        "metadata_url": (
                            "https://github.com/DiogoRibeiro7/data/blob/44444444444444444"
                            "44444444444444444444444/datasets/example-population/metadata.yaml"
                        ),
                        "redistribution": "allowed",
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "source": {
                            "publisher": "Example publisher",
                            "snapshot": "2024",
                            "url": "https://example.org/example-population",
                        },
                        "title": "Example population",
                    },
                    {
                        "dataset_id": "example-prices",
                        "description": "Example regional prices, synthetic values",
                        "license_name": "CC BY 4.0",
                        "license_url": "https://creativecommons.org/licenses/by/4.0/",
                        "metadata_url": (
                            "https://github.com/DiogoRibeiro7/data/blob/44444444444444444"
                            "44444444444444444444444/datasets/example-prices/metadata.yaml"
                        ),
                        "redistribution": "allowed",
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "source": {
                            "publisher": "Example publisher",
                            "snapshot": "2024",
                            "url": "https://example.org/example-prices",
                        },
                        "title": "Example regional prices",
                    },
                ],
                "tables": [
                    {
                        "artifact": (
                            "parquet/a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11"
                            "fd2addd1cc1b.parquet"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                            },
                            {
                                "name": "region",
                                "nullable": False,
                                "type": "VARCHAR",
                            },
                            {
                                "name": "price",
                                "nullable": True,
                                "type": "DOUBLE",
                            },
                            {
                                "name": "provisional",
                                "nullable": False,
                                "type": "BOOLEAN",
                            },
                        ],
                        "dataset_id": "example-prices.regional_price",
                        "format": "csv",
                        "grain": [
                            "year",
                            "region",
                        ],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": (
                            "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                        ),
                        "rows": 4,
                        "size_bytes": 627,
                        "sources": [
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2023.csv",
                                "sha256": (
                                    "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd3677"
                                    "3501948a25d4"
                                ),
                                "size_bytes": 76,
                            },
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2024.csv",
                                "sha256": (
                                    "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e3"
                                    "9a56d3734a35"
                                ),
                                "size_bytes": 69,
                            },
                        ],
                    },
                    {
                        "artifact": (
                            "parquet/425d15c092d83a50beabef319b1cb0f634f25517264d417a9828"
                            "94556eb14f14.parquet"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                            },
                            {
                                "name": "population",
                                "nullable": False,
                                "type": "BIGINT",
                            },
                        ],
                        "dataset_id": "example-population.annual",
                        "format": "csv",
                        "grain": [
                            "year",
                        ],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": (
                            "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                        ),
                        "rows": 3,
                        "size_bytes": 374,
                        "sources": [
                            {
                                "dataset_id": "example-population",
                                "path": "datasets/example-population/raw/population.csv",
                                "sha256": (
                                    "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da"
                                    "4328e930bbe5"
                                ),
                                "size_bytes": 46,
                            },
                        ],
                    },
                ],
                "vintage_sha256": (
                    "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                ),
            },
            "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json": {
                "catalog_sha256": (
                    "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "schema_version": 1,
            },
        },
        "published": {
            "acceptance_key": (
                "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json"
            ),
            "catalog_sha256": "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a",
            "inventory_sha256": "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9",
            "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
            "recipe_sha256": "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879",
            "registry_catalog_sha256": (
                "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
            ),
            "registry_commit": "4444444444444444444444444444444444444444",
            "selected_bytes": 191,
            "selected_objects": 3,
            "status": "published",
            "tables": [
                {
                    "catalog_sha256": (
                        "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                    ),
                    "columns": [
                        {
                            "name": "year",
                            "nullable": False,
                            "type": "INTEGER",
                            "unit": None,
                        },
                        {
                            "name": "population",
                            "nullable": False,
                            "type": "BIGINT",
                            "unit": None,
                        },
                    ],
                    "curation_manifest_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "dataset_id": "example-population.annual",
                    "description": "Example population",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": [
                        "year",
                    ],
                    "inventory_sha256": (
                        "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                    ),
                    "registry_catalog_sha256": (
                        "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                    ),
                    "registry_commit": "4444444444444444444444444444444444444444",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 3,
                    "size_bytes": 374,
                    "source_inputs": [
                        {
                            "dataset_id": "example-population",
                            "path": "datasets/example-population/raw/population.csv",
                            "sha256": (
                                "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da4328e930bbe5"
                            ),
                            "size_bytes": 46,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example-population",
                            "description": "Example population, synthetic values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/4444444444444"
                                "444444444444444444444444444/datasets/example-population/"
                                "metadata.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example-population",
                                    "path": "datasets/example-population/raw/population.csv",
                                    "sha256": (
                                        "67795a3a14647e726c3e9070bae994c878033ce1950c997c"
                                        "c4da4328e930bbe5"
                                    ),
                                    "size_bytes": 46,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "4444444444444444444444444444444444444444",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2024",
                                "url": "https://example.org/example-population",
                            },
                            "title": "Example population",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "year_column": None,
                },
                {
                    "catalog_sha256": (
                        "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                    ),
                    "columns": [
                        {
                            "name": "year",
                            "nullable": False,
                            "type": "INTEGER",
                            "unit": None,
                        },
                        {
                            "name": "region",
                            "nullable": False,
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "price",
                            "nullable": True,
                            "type": "DOUBLE",
                            "unit": None,
                        },
                        {
                            "name": "provisional",
                            "nullable": False,
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                    ],
                    "curation_manifest_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "dataset_id": "example-prices.regional_price",
                    "description": "Example regional prices",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": [
                        "year",
                        "region",
                    ],
                    "inventory_sha256": (
                        "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                    ),
                    "registry_catalog_sha256": (
                        "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                    ),
                    "registry_commit": "4444444444444444444444444444444444444444",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 4,
                    "size_bytes": 627,
                    "source_inputs": [
                        {
                            "dataset_id": "example-prices",
                            "path": "datasets/example-prices/raw/2023.csv",
                            "sha256": (
                                "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd36773501948a25d4"
                            ),
                            "size_bytes": 76,
                        },
                        {
                            "dataset_id": "example-prices",
                            "path": "datasets/example-prices/raw/2024.csv",
                            "sha256": (
                                "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e39a56d3734a35"
                            ),
                            "size_bytes": 69,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example-prices",
                            "description": "Example regional prices, synthetic values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/4444444444444"
                                "444444444444444444444444444/datasets/example-prices/meta"
                                "data.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example-prices",
                                    "path": "datasets/example-prices/raw/2023.csv",
                                    "sha256": (
                                        "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd"
                                        "36773501948a25d4"
                                    ),
                                    "size_bytes": 76,
                                },
                                {
                                    "dataset_id": "example-prices",
                                    "path": "datasets/example-prices/raw/2024.csv",
                                    "sha256": (
                                        "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed5"
                                        "21e39a56d3734a35"
                                    ),
                                    "size_bytes": 69,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "4444444444444444444444444444444444444444",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2024",
                                "url": "https://example.org/example-prices",
                            },
                            "title": "Example regional prices",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "year_column": None,
                },
            ],
        },
        "refusals": {
            "acceptance_indented": (
                "ResearchDataError: Invalid immutable refresh acceptance record."
            ),
            "acceptance_not_json": "JSONDecodeError: Expecting value: line 1 column 1 (char 0)",
            "acceptance_other_catalogue": "ResearchDataError: Expected a regular local artifact.",
            "acceptance_other_job": (
                "ResearchDataError: Invalid immutable refresh acceptance record."
            ),
            "acceptance_schema": "ResearchDataError: Invalid immutable refresh acceptance record.",
            "artifact_kept": True,
            "artifact_refresh": (
                "ResearchDataError: Archived Parquet bytes failed refresh verification."
            ),
            "artifact_verify": (
                "ResearchDataError: Archived Parquet bytes failed refresh verification."
            ),
            "cache_in_scratch": (
                "ResearchDataError: Refresh scratch directory overlaps the raw cache."
            ),
            "catalogue_changed": "ResearchDataError: Catalogue checksum or byte budget differs.",
            "inventory_changed": "ResearchDataError: Refresh inputs changed after preflight.",
            "raw_missing": "RawDataError: Raw object is not in the offline cache.",
            "raw_missing_left": [
                [],
                {},
            ],
            "recipe_changed_refresh": "ResearchDataError: Refresh inputs changed after preflight.",
            "recipe_changed_verify": "ResearchDataError: Refresh inputs changed after preflight.",
            "scratch_in_cache": (
                "ResearchDataError: Refresh scratch directory overlaps the raw cache."
            ),
            "unaccepted": "ResearchDataError: Expected a regular local artifact.",
        },
        "reused": {
            "acceptance_key": (
                "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json"
            ),
            "catalog_sha256": "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a",
            "inventory_sha256": "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9",
            "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
            "recipe_sha256": "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879",
            "registry_catalog_sha256": (
                "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
            ),
            "registry_commit": "4444444444444444444444444444444444444444",
            "selected_bytes": 191,
            "selected_objects": 3,
            "status": "reused",
            "tables": [
                {
                    "catalog_sha256": (
                        "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                    ),
                    "columns": [
                        {
                            "name": "year",
                            "nullable": False,
                            "type": "INTEGER",
                            "unit": None,
                        },
                        {
                            "name": "population",
                            "nullable": False,
                            "type": "BIGINT",
                            "unit": None,
                        },
                    ],
                    "curation_manifest_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "dataset_id": "example-population.annual",
                    "description": "Example population",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": [
                        "year",
                    ],
                    "inventory_sha256": (
                        "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                    ),
                    "registry_catalog_sha256": (
                        "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                    ),
                    "registry_commit": "4444444444444444444444444444444444444444",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 3,
                    "size_bytes": 374,
                    "source_inputs": [
                        {
                            "dataset_id": "example-population",
                            "path": "datasets/example-population/raw/population.csv",
                            "sha256": (
                                "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da4328e930bbe5"
                            ),
                            "size_bytes": 46,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example-population",
                            "description": "Example population, synthetic values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/4444444444444"
                                "444444444444444444444444444/datasets/example-population/"
                                "metadata.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example-population",
                                    "path": "datasets/example-population/raw/population.csv",
                                    "sha256": (
                                        "67795a3a14647e726c3e9070bae994c878033ce1950c997c"
                                        "c4da4328e930bbe5"
                                    ),
                                    "size_bytes": 46,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "4444444444444444444444444444444444444444",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2024",
                                "url": "https://example.org/example-population",
                            },
                            "title": "Example population",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "year_column": None,
                },
                {
                    "catalog_sha256": (
                        "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                    ),
                    "columns": [
                        {
                            "name": "year",
                            "nullable": False,
                            "type": "INTEGER",
                            "unit": None,
                        },
                        {
                            "name": "region",
                            "nullable": False,
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "price",
                            "nullable": True,
                            "type": "DOUBLE",
                            "unit": None,
                        },
                        {
                            "name": "provisional",
                            "nullable": False,
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                    ],
                    "curation_manifest_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "dataset_id": "example-prices.regional_price",
                    "description": "Example regional prices",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": [
                        "year",
                        "region",
                    ],
                    "inventory_sha256": (
                        "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                    ),
                    "registry_catalog_sha256": (
                        "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                    ),
                    "registry_commit": "4444444444444444444444444444444444444444",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 4,
                    "size_bytes": 627,
                    "source_inputs": [
                        {
                            "dataset_id": "example-prices",
                            "path": "datasets/example-prices/raw/2023.csv",
                            "sha256": (
                                "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd36773501948a25d4"
                            ),
                            "size_bytes": 76,
                        },
                        {
                            "dataset_id": "example-prices",
                            "path": "datasets/example-prices/raw/2024.csv",
                            "sha256": (
                                "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e39a56d3734a35"
                            ),
                            "size_bytes": 69,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example-prices",
                            "description": "Example regional prices, synthetic values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/4444444444444"
                                "444444444444444444444444444/datasets/example-prices/meta"
                                "data.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example-prices",
                                    "path": "datasets/example-prices/raw/2023.csv",
                                    "sha256": (
                                        "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd"
                                        "36773501948a25d4"
                                    ),
                                    "size_bytes": 76,
                                },
                                {
                                    "dataset_id": "example-prices",
                                    "path": "datasets/example-prices/raw/2024.csv",
                                    "sha256": (
                                        "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed5"
                                        "21e39a56d3734a35"
                                    ),
                                    "size_bytes": 69,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "4444444444444444444444444444444444444444",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2024",
                                "url": "https://example.org/example-prices",
                            },
                            "title": "Example regional prices",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "year_column": None,
                },
            ],
        },
        "reused_archive": True,
        "reused_left": [
            False,
            [],
        ],
        "verified": {
            "acceptance_key": (
                "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json"
            ),
            "catalog_sha256": "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a",
            "inventory_sha256": "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9",
            "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
            "recipe_sha256": "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879",
            "registry_catalog_sha256": (
                "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
            ),
            "registry_commit": "4444444444444444444444444444444444444444",
            "selected_bytes": 191,
            "selected_objects": 3,
            "status": "verified",
            "tables": [
                {
                    "catalog_sha256": (
                        "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                    ),
                    "columns": [
                        {
                            "name": "year",
                            "nullable": False,
                            "type": "INTEGER",
                            "unit": None,
                        },
                        {
                            "name": "population",
                            "nullable": False,
                            "type": "BIGINT",
                            "unit": None,
                        },
                    ],
                    "curation_manifest_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "dataset_id": "example-population.annual",
                    "description": "Example population",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": [
                        "year",
                    ],
                    "inventory_sha256": (
                        "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                    ),
                    "registry_catalog_sha256": (
                        "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                    ),
                    "registry_commit": "4444444444444444444444444444444444444444",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 3,
                    "size_bytes": 374,
                    "source_inputs": [
                        {
                            "dataset_id": "example-population",
                            "path": "datasets/example-population/raw/population.csv",
                            "sha256": (
                                "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da4328e930bbe5"
                            ),
                            "size_bytes": 46,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example-population",
                            "description": "Example population, synthetic values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/4444444444444"
                                "444444444444444444444444444/datasets/example-population/"
                                "metadata.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example-population",
                                    "path": "datasets/example-population/raw/population.csv",
                                    "sha256": (
                                        "67795a3a14647e726c3e9070bae994c878033ce1950c997c"
                                        "c4da4328e930bbe5"
                                    ),
                                    "size_bytes": 46,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "4444444444444444444444444444444444444444",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2024",
                                "url": "https://example.org/example-population",
                            },
                            "title": "Example population",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "year_column": None,
                },
                {
                    "catalog_sha256": (
                        "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                    ),
                    "columns": [
                        {
                            "name": "year",
                            "nullable": False,
                            "type": "INTEGER",
                            "unit": None,
                        },
                        {
                            "name": "region",
                            "nullable": False,
                            "type": "VARCHAR",
                            "unit": None,
                        },
                        {
                            "name": "price",
                            "nullable": True,
                            "type": "DOUBLE",
                            "unit": None,
                        },
                        {
                            "name": "provisional",
                            "nullable": False,
                            "type": "BOOLEAN",
                            "unit": None,
                        },
                    ],
                    "curation_manifest_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "dataset_id": "example-prices.regional_price",
                    "description": "Example regional prices",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": [
                        "year",
                        "region",
                    ],
                    "inventory_sha256": (
                        "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                    ),
                    "registry_catalog_sha256": (
                        "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                    ),
                    "registry_commit": "4444444444444444444444444444444444444444",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 4,
                    "size_bytes": 627,
                    "source_inputs": [
                        {
                            "dataset_id": "example-prices",
                            "path": "datasets/example-prices/raw/2023.csv",
                            "sha256": (
                                "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd36773501948a25d4"
                            ),
                            "size_bytes": 76,
                        },
                        {
                            "dataset_id": "example-prices",
                            "path": "datasets/example-prices/raw/2024.csv",
                            "sha256": (
                                "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e39a56d3734a35"
                            ),
                            "size_bytes": 69,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example-prices",
                            "description": "Example regional prices, synthetic values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/4444444444444"
                                "444444444444444444444444444/datasets/example-prices/meta"
                                "data.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example-prices",
                                    "path": "datasets/example-prices/raw/2023.csv",
                                    "sha256": (
                                        "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd"
                                        "36773501948a25d4"
                                    ),
                                    "size_bytes": 76,
                                },
                                {
                                    "dataset_id": "example-prices",
                                    "path": "datasets/example-prices/raw/2024.csv",
                                    "sha256": (
                                        "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed5"
                                        "21e39a56d3734a35"
                                    ),
                                    "size_bytes": 69,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "4444444444444444444444444444444444444444",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2024",
                                "url": "https://example.org/example-prices",
                            },
                            "title": "Example regional prices",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                    ),
                    "year_column": None,
                },
            ],
        },
        "work_after": [],
    },
    "refresh_command": {
        "apply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance_key": (
                    "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2"
                    "316ec47d3e5.json"
                ),
                "catalog_sha256": (
                    "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                ),
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "published",
                "tables": [
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "population",
                                "nullable": False,
                                "type": "BIGINT",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-population.annual",
                        "description": "Example population",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 3,
                        "size_bytes": 374,
                        "source_inputs": [
                            {
                                "dataset_id": "example-population",
                                "path": "datasets/example-population/raw/population.csv",
                                "sha256": (
                                    "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da"
                                    "4328e930bbe5"
                                ),
                                "size_bytes": 46,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-population",
                                "description": "Example population, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pop"
                                    "ulation/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-population",
                                        "path": "datasets/example-population/raw/population.csv",
                                        "sha256": (
                                            "67795a3a14647e726c3e9070bae994c878033ce1950c"
                                            "997cc4da4328e930bbe5"
                                        ),
                                        "size_bytes": 46,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-population",
                                },
                                "title": "Example population",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "region",
                                "nullable": False,
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "price",
                                "nullable": True,
                                "type": "DOUBLE",
                                "unit": None,
                            },
                            {
                                "name": "provisional",
                                "nullable": False,
                                "type": "BOOLEAN",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-prices.regional_price",
                        "description": "Example regional prices",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                            "region",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 4,
                        "size_bytes": 627,
                        "source_inputs": [
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2023.csv",
                                "sha256": (
                                    "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd3677"
                                    "3501948a25d4"
                                ),
                                "size_bytes": 76,
                            },
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2024.csv",
                                "sha256": (
                                    "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e3"
                                    "9a56d3734a35"
                                ),
                                "size_bytes": 69,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-prices",
                                "description": "Example regional prices, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pri"
                                    "ces/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2023.csv",
                                        "sha256": (
                                            "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a"
                                            "1dfd36773501948a25d4"
                                        ),
                                        "size_bytes": 76,
                                    },
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2024.csv",
                                        "sha256": (
                                            "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b"
                                            "1ed521e39a56d3734a35"
                                        ),
                                        "size_bytes": 69,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-prices",
                                },
                                "title": "Example regional prices",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                ],
            },
        },
        "archive": {
            "catalog/v2/f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a.json": (
                "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
            ),
            "parquet/v1/425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14.parquet": (
                "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
            ),
            "parquet/v1/a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b.parquet": (
                "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
            ),
            "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5.json": (
                "d23a884a1770144a3d6a22074a89fca604de10a41ca94bd2f97df68328a951d3"
            ),
        },
        "plan": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "planned",
                "tables": [
                    "example-prices.regional_price",
                    "example-population.annual",
                ],
                "writes": False,
            },
        },
        "reapply": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance_key": (
                    "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2"
                    "316ec47d3e5.json"
                ),
                "catalog_sha256": (
                    "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                ),
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "reused",
                "tables": [
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "population",
                                "nullable": False,
                                "type": "BIGINT",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-population.annual",
                        "description": "Example population",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 3,
                        "size_bytes": 374,
                        "source_inputs": [
                            {
                                "dataset_id": "example-population",
                                "path": "datasets/example-population/raw/population.csv",
                                "sha256": (
                                    "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da"
                                    "4328e930bbe5"
                                ),
                                "size_bytes": 46,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-population",
                                "description": "Example population, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pop"
                                    "ulation/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-population",
                                        "path": "datasets/example-population/raw/population.csv",
                                        "sha256": (
                                            "67795a3a14647e726c3e9070bae994c878033ce1950c"
                                            "997cc4da4328e930bbe5"
                                        ),
                                        "size_bytes": 46,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-population",
                                },
                                "title": "Example population",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "region",
                                "nullable": False,
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "price",
                                "nullable": True,
                                "type": "DOUBLE",
                                "unit": None,
                            },
                            {
                                "name": "provisional",
                                "nullable": False,
                                "type": "BOOLEAN",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-prices.regional_price",
                        "description": "Example regional prices",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                            "region",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 4,
                        "size_bytes": 627,
                        "source_inputs": [
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2023.csv",
                                "sha256": (
                                    "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd3677"
                                    "3501948a25d4"
                                ),
                                "size_bytes": 76,
                            },
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2024.csv",
                                "sha256": (
                                    "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e3"
                                    "9a56d3734a35"
                                ),
                                "size_bytes": 69,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-prices",
                                "description": "Example regional prices, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pri"
                                    "ces/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2023.csv",
                                        "sha256": (
                                            "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a"
                                            "1dfd36773501948a25d4"
                                        ),
                                        "size_bytes": 76,
                                    },
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2024.csv",
                                        "sha256": (
                                            "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b"
                                            "1ed521e39a56d3734a35"
                                        ),
                                        "size_bytes": 69,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-prices",
                                },
                                "title": "Example regional prices",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                ],
            },
        },
        "refusals": {
            "abbreviated": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: the following "
                    "arguments are required: --job"
                ),
                "stdout": "",
            },
            "archive_in_cache": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
            "archive_in_work": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
            "backend": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: argument "
                    "--archive-backend: invalid choice: 's3' (choose from local, r2)"
                ),
                "stdout": "",
            },
            "changed_plan": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
            "changed_verify": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
            "missing_archive": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
            "no_archive_root": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: Select a local archive root."
                ),
                "stdout": "",
            },
            "no_backend": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: Select an explicit archive backend."
                ),
                "stdout": "",
            },
            "no_job": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: the following "
                    "arguments are required: --job"
                ),
                "stdout": "",
            },
            "no_work_root": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: Select a private "
                    "refresh scratch directory."
                ),
                "stdout": "",
            },
            "offline_miss": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
            "operation": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: argument operation: "
                    "invalid choice: 'publish' (choose from plan, apply, verify)"
                ),
                "stdout": "",
            },
            "r2_archive": {
                "status": 2,
                "stderr": (
                    "Object storage role curated-read is not usable.; missing: "
                    "DPL_CURATED_BUCKET, DPL_CURATED_ENDPOINT, "
                    "DPL_CURATED_READ_ACCESS_KEY_ID, DPL_CURATED_READ_SECRET_ACCESS_KEY"
                ),
                "stdout": "",
            },
            "r2_mirror": {
                "status": 2,
                "stderr": (
                    "Object storage role raw-mirror-read is not usable.; missing: "
                    "DPL_MIRROR_BUCKET, DPL_MIRROR_ENDPOINT, "
                    "DPL_MIRROR_ACCESS_KEY_ID, DPL_MIRROR_SECRET_ACCESS_KEY"
                ),
                "stdout": "",
            },
            "raw_backend": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: argument "
                    "--raw-backend: invalid choice: 'local' (choose from offline, r2)"
                ),
                "stdout": "",
            },
            "root_for_r2": {
                "status": 2,
                "stderr": (
                    "data-platform-lab research-refresh: error: --archive-root "
                    "requires the local archive backend."
                ),
                "stdout": "",
            },
            "work_in_cache": {
                "status": 1,
                "stderr": (
                    "Research refresh failed; inspect reviewed inputs, archive and mirror access."
                ),
                "stdout": "",
            },
        },
        "verify": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance_key": (
                    "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2"
                    "316ec47d3e5.json"
                ),
                "catalog_sha256": (
                    "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                ),
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "verified",
                "tables": [
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "population",
                                "nullable": False,
                                "type": "BIGINT",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-population.annual",
                        "description": "Example population",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 3,
                        "size_bytes": 374,
                        "source_inputs": [
                            {
                                "dataset_id": "example-population",
                                "path": "datasets/example-population/raw/population.csv",
                                "sha256": (
                                    "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da"
                                    "4328e930bbe5"
                                ),
                                "size_bytes": 46,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-population",
                                "description": "Example population, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pop"
                                    "ulation/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-population",
                                        "path": "datasets/example-population/raw/population.csv",
                                        "sha256": (
                                            "67795a3a14647e726c3e9070bae994c878033ce1950c"
                                            "997cc4da4328e930bbe5"
                                        ),
                                        "size_bytes": 46,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-population",
                                },
                                "title": "Example population",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "region",
                                "nullable": False,
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "price",
                                "nullable": True,
                                "type": "DOUBLE",
                                "unit": None,
                            },
                            {
                                "name": "provisional",
                                "nullable": False,
                                "type": "BOOLEAN",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-prices.regional_price",
                        "description": "Example regional prices",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                            "region",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 4,
                        "size_bytes": 627,
                        "source_inputs": [
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2023.csv",
                                "sha256": (
                                    "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd3677"
                                    "3501948a25d4"
                                ),
                                "size_bytes": 76,
                            },
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2024.csv",
                                "sha256": (
                                    "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e3"
                                    "9a56d3734a35"
                                ),
                                "size_bytes": 69,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-prices",
                                "description": "Example regional prices, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pri"
                                    "ces/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2023.csv",
                                        "sha256": (
                                            "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a"
                                            "1dfd36773501948a25d4"
                                        ),
                                        "size_bytes": 76,
                                    },
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2024.csv",
                                        "sha256": (
                                            "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b"
                                            "1ed521e39a56d3734a35"
                                        ),
                                        "size_bytes": 69,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-prices",
                                },
                                "title": "Example regional prices",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                ],
            },
        },
        "verify_r2_mirror": {
            "status": 0,
            "stderr": "",
            "stdout": {
                "acceptance_key": (
                    "refresh/v1/41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2"
                    "316ec47d3e5.json"
                ),
                "catalog_sha256": (
                    "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                ),
                "inventory_sha256": (
                    "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                ),
                "job_sha256": "41b7d4ee68044f3e339544bc67fc4945b3b3f23b4abbeeab97ed2316ec47d3e5",
                "recipe_sha256": (
                    "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                ),
                "registry_catalog_sha256": (
                    "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                ),
                "registry_commit": "4444444444444444444444444444444444444444",
                "selected_bytes": 191,
                "selected_objects": 3,
                "status": "verified",
                "tables": [
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "population",
                                "nullable": False,
                                "type": "BIGINT",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-population.annual",
                        "description": "Example population",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "425d15c092d83a50beabef319b1cb0f634f25517264d417a982894556eb14f14"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 3,
                        "size_bytes": 374,
                        "source_inputs": [
                            {
                                "dataset_id": "example-population",
                                "path": "datasets/example-population/raw/population.csv",
                                "sha256": (
                                    "67795a3a14647e726c3e9070bae994c878033ce1950c997cc4da"
                                    "4328e930bbe5"
                                ),
                                "size_bytes": 46,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-population",
                                "description": "Example population, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pop"
                                    "ulation/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-population",
                                        "path": "datasets/example-population/raw/population.csv",
                                        "sha256": (
                                            "67795a3a14647e726c3e9070bae994c878033ce1950c"
                                            "997cc4da4328e930bbe5"
                                        ),
                                        "size_bytes": 46,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-population",
                                },
                                "title": "Example population",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                    {
                        "catalog_sha256": (
                            "f43a4ea713c7044063adce21e0cad48df2a35870c8b7cabc4c1836e36ce9592a"
                        ),
                        "columns": [
                            {
                                "name": "year",
                                "nullable": False,
                                "type": "INTEGER",
                                "unit": None,
                            },
                            {
                                "name": "region",
                                "nullable": False,
                                "type": "VARCHAR",
                                "unit": None,
                            },
                            {
                                "name": "price",
                                "nullable": True,
                                "type": "DOUBLE",
                                "unit": None,
                            },
                            {
                                "name": "provisional",
                                "nullable": False,
                                "type": "BOOLEAN",
                                "unit": None,
                            },
                        ],
                        "curation_manifest_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "dataset_id": "example-prices.regional_price",
                        "description": "Example regional prices",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": [
                            "year",
                            "region",
                        ],
                        "inventory_sha256": (
                            "34ce46c3189c3a6f9b0eb8fafd78d3012820fb8cf360b62a72b74deb195da6f9"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "parquet_sha256": (
                            "a70c88f75da01869654f07b370ca8f63a197ee8db6a122f22b11fd2addd1cc1b"
                        ),
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "405e6f821402aa3ab0327ff2da0449b8da4fa489fee940830482962bc2a80879"
                        ),
                        "registry_catalog_sha256": (
                            "de2e619a6895e9ff675bfe47e4007c285eba7eac9d53d095d9ca18986d65fd78"
                        ),
                        "registry_commit": "4444444444444444444444444444444444444444",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 4,
                        "size_bytes": 627,
                        "source_inputs": [
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2023.csv",
                                "sha256": (
                                    "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a1dfd3677"
                                    "3501948a25d4"
                                ),
                                "size_bytes": 76,
                            },
                            {
                                "dataset_id": "example-prices",
                                "path": "datasets/example-prices/raw/2024.csv",
                                "sha256": (
                                    "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b1ed521e3"
                                    "9a56d3734a35"
                                ),
                                "size_bytes": 69,
                            },
                        ],
                        "sources": [
                            {
                                "dataset_id": "example-prices",
                                "description": "Example regional prices, synthetic values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/444444444"
                                    "4444444444444444444444444444444/datasets/example-pri"
                                    "ces/metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2023.csv",
                                        "sha256": (
                                            "e843285d7eaf34cd6a7e38e056d09f3e3d0a56b3780a"
                                            "1dfd36773501948a25d4"
                                        ),
                                        "size_bytes": 76,
                                    },
                                    {
                                        "dataset_id": "example-prices",
                                        "path": "datasets/example-prices/raw/2024.csv",
                                        "sha256": (
                                            "c0ebd4ff92d5205c11a11ad8b09699fc986605acb14b"
                                            "1ed521e39a56d3734a35"
                                        ),
                                        "size_bytes": 69,
                                    },
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "4444444444444444444444444444444444444444",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2024",
                                    "url": "https://example.org/example-prices",
                                },
                                "title": "Example regional prices",
                            },
                        ],
                        "state": "archived_parquet",
                        "vintage_sha256": (
                            "67688681ffe9270de28e42682176f33b5efd3a850f2789a33a46b8e3246a2017"
                        ),
                        "year_column": None,
                    },
                ],
            },
        },
    },
}


# The pipelines' modules in the lab's roles.


@pytest.fixture(scope="module")
def results() -> Iterator[dict[str, Any]]:
    """The scenarios' results, in a short scratch directory (see P6-2's ``_layout``)."""
    modules = SimpleNamespace(
        refresh=refresh,
        refresh_cli=refresh_cli,
        definitions=definitions,
        adapters=adapters,
        adapters_cli=adapters_cli,
        research_cli=research_cli,
        catalogue=catalogue,
        raw=mirror,
        bronze=bronze,
        silver=silver,
        gold=gold,
        gold_cli=gold_cli,
        deploy=deploy,
        deploy_cli=deploy_cli,
        postgres=postgres,
        curation=curation,
        handoff=registry_handoff,
        fetch=registry_fetch,
        LocalBlobStore=LocalBlobStore,
        gdp=gdp_compatibility,
        serving=serving_compatibility,
        ons=ons_compatibility,
    )
    with tempfile.TemporaryDirectory(prefix="rr-") as scratch:
        yield scenarios(modules, Path(scratch))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]
