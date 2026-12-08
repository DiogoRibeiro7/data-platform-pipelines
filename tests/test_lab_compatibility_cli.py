"""Byte-equality with data-platform-lab for the P6-10 composed command line.

The control plane's hosted workflows run the lab's umbrella command, ``data-platform-lab
<command>``, and will run the same commands through this package's dispatcher instead. The commands
that this pull request adds are connectors' ``config``, ``gcp``, ``bigquery``, ``firestore``,
``mongodb``, ``motherduck`` and ``tidb``, and the lakehouse's ``generic-curate``, ``raw-data``,
``raw-inventory`` and ``partitioned-data`` (:mod:`data_platform_pipelines.cli.composed`). For each,
the help of the command and of every operation, the usage errors and exit statuses of a missing or
an unknown operation, and refusals before any connection (missing settings, requests refused
offline) must be the lab's; so must the provider commands' use of the lakehouse's pinned-source
resolver and Parquet export on a pinned table, which the lab's entry point installs.

Every expected value below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a
``git archive`` export in a virtual environment of its own with every extra: DataExcept 1.2.0,
DuckDB 2.0.1 and pyarrow 26.0.1, on Python 3.13), and frozen here. The scenario code is shared: it
is the code that ran against the lab. The pinned table is the generic Silver batch of
``tests/support/generic_archive.py``, archived in a local directory and loaded into a cache
there; no command is given a setting, and none connects to anything. Paths under the scratch
directory are given a neutral name, since they differ per run and per platform. Help and usage
are compared on one line, since argparse wraps them differently from Python 3.11 to 3.14; on
Python 3.13, before they were put on one line, the lab's and this package's texts were the same
bytes.

The lab's package root (``data_platform_lab/__init__.py``) registers deployment state that some
outcomes show; this package registers none. Those outcomes, and only those, differ here
(``REGISTERED``):

* ``config quota --help`` lists the registered providers' IDs as the choices of ``--provider``.
  The lab registers its eleven providers (``config/providers.py``); here none is registered until
  a composition root installs its own, so the choices are empty.
* The lab sets connectors' TiDB default database, so ``TIDB_DATABASE`` is optional there; here,
  as in connectors, it is a required setting, which the refusals of ``tidb check``, ``verify`` and
  ``tiflash`` list as missing.
* The lab sets connectors' default ``--cache-root`` of the provider commands to its research
  cache; here it is connectors' own.
* The lab registers the resolver of its source contracts, which ``raw-data --contract`` uses;
  those contracts stay in the lab, so here none is registered. Both exit with status 1: the lab
  because its resolver cannot read a missing contract, and this package because there is no
  resolver, which its one line of standard error says instead of the lab's resolution failure.

The lab also sets the seeds of the MongoDB and MotherDuck probe vectors, which only probes of a
live database use. ``test_registering_what_the_lab_registers_restores_every_outcome`` registers
the same kind of state as the lab's package root, with neutral values where an outcome does not
show the value, and then every outcome is the lab's.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.cli import motherduck, support
from data_platform_connectors.providers import registry as providers
from data_platform_connectors.relational.tidb import settings as tidb_settings
from data_platform_core.config.providers import Provider
from data_platform_core.tables import PublicationError
from data_platform_lakehouse.raw import extensions as raw_extensions
from data_platform_lakehouse.raw.mirror import RawResolver
from support import generic_archive

from data_platform_pipelines.cli import composed
from data_platform_pipelines.cli import main as dispatcher

pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

SOURCE_COMMIT = "25de60cffd6169023c4c836128a8d410d61d6548"
"""The lab's main when this pull request was written: connectors 0.2.0 and the lakehouse 0.2.0,
whose modules the lab's command imports as aliases (the lab's pull requests #189 and #192)."""


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's umbrella
# command (cli/main.py) at SOURCE_COMMIT. ``scenarios`` takes ``modules`` and an empty scratch
# directory. ``modules`` holds ``dispatch``, the umbrella command's ``main`` (the lab's, or this
# package's dispatcher); ``support``, connectors' CLI support module, which the lab's
# ``publishing.cli_support`` is an alias of; and ``batch``, which writes the generic Silver batch of
# tests/support/generic_archive.py into a new directory and returns its ``research-data``
# arguments.

COMMANDS: dict[str, tuple[str, ...]] = {
    "config": ("files", "check", "roles", "providers", "quota"),
    "gcp": ("check", "auth", "health", "capabilities", "quota"),
    "bigquery": ("inspect", "query-plan", "query", "publish", "verify", "publications"),
    "firestore": ("inspect", "query", "publish", "verify"),
    "mongodb": (
        "check",
        "connect",
        "tier",
        "access",
        "capabilities",
        "inspect",
        "quota",
        "publish",
        "reconcile",
    ),
    "motherduck": (
        "check",
        "connect",
        "capabilities",
        "inspect",
        "quota",
        "publish",
        "reconcile",
        "compare",
        "query",
    ),
    "tidb": (
        "check",
        "connect",
        "identities",
        "capabilities",
        "publish",
        "verify",
        "tiflash",
        "quota",
    ),
    "generic-curate": (),
    "raw-data": (),
    "raw-inventory": (),
    "partitioned-data": (),
}
"""The commands compared, each with the operations whose help is compared too."""
KEEP = frozenset(
    {
        "COMSPEC",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "PATH",
        "PATHEXT",
        "SYSTEMDRIVE",
        "SYSTEMROOT",
        "TEMP",
        "TMP",
        "TMPDIR",
        "WINDIR",
    }
)
"""The variables a command keeps: no setting, no ``DPL_ENV_DIR``, no CI or colour switch."""
DATASET = "example.observations"
"""The table of the generic Silver batch that the provider commands resolve by its pins."""


@contextlib.contextmanager
def _command_line(directory: Path) -> Iterator[None]:
    """Run in ``directory``, which holds no environment file, with a scrubbed environment.

    The home directory is ``directory/home``, so that no default cache is the user's.
    """
    saved = dict(os.environ)
    here = Path.cwd()
    for name in [name for name in os.environ if name.upper() not in KEEP]:
        del os.environ[name]
    os.environ["COLUMNS"] = "80"
    os.environ["HOME"] = os.environ["USERPROFILE"] = str(directory / "home")
    os.chdir(directory)
    try:
        yield
    finally:
        os.chdir(here)
        os.environ.clear()
        os.environ.update(saved)


def _neutral(text: str, scratch: Path) -> str:
    """``text`` with the scratch directory as ``<scratch>`` and POSIX separators after it."""
    for depth in (4, 2, 1):
        text = text.replace(str(scratch).replace("\\", "\\" * depth), "<scratch>")
    return re.sub(r"<scratch>[^\s'\"]*", lambda match: re.sub(r"\\+", "/", match[0]), text)


def _words(text: str) -> str:
    """Help or usage on one line, with the choices an "invalid choice" error lists unquoted.

    Python 3.11 to 3.14 wrap argparse's help and usage at different points, and 3.12.8 and
    3.13.1 stopped quoting those choices; the words are the parser's either way.
    """
    text = re.sub(r"\(choose from [^)]*\)", lambda match: match[0].replace("'", ""), text)
    return " ".join(text.split())


def _run(modules: SimpleNamespace, scratch: Path, *argv: str) -> dict[str, Any]:
    """Exit status and output of ``data-platform-lab <argv>``: JSON parsed, help on one line.

    An exception that is not ``SystemExit`` is recorded as the status, by its class and message.
    """
    out, err = io.StringIO(), io.StringIO()
    status: Any = 0
    with (
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
        _command_line(scratch),
    ):
        try:
            modules.dispatch(list(argv))
        except SystemExit as stop:
            status = stop.code
        except Exception as error:
            status = f"{type(error).__name__}: {error}"
    stdout: Any = _neutral(out.getvalue(), scratch)
    if stdout.startswith("usage: "):
        stdout = _words(stdout)
    with contextlib.suppress(ValueError):
        stdout = json.loads(stdout)
    stderr = _neutral(err.getvalue(), scratch)
    if stderr.startswith("usage: "):
        stderr = _words(stderr)
    return {"status": status, "stdout": stdout, "stderr": stderr}


def scenarios(modules: SimpleNamespace, scratch: Path) -> dict[str, Any]:
    """Every compared outcome, named by its command line with each SHA-256 shortened."""
    results: dict[str, Any] = {}

    def run(*argv: str) -> dict[str, Any]:
        name = _neutral(" ".join(argv), scratch)
        name = re.sub(r"\b([0-9a-f]{8})[0-9a-f]{56}\b", r"\1...", name)
        while name in results:
            name += " (again)"
        results[name] = outcome = _run(modules, scratch, *argv)
        return outcome

    # Help, and the usage errors of a missing or unknown operation.
    for command, operations in COMMANDS.items():
        run(command, "--help")
        for operation in operations:
            run(command, operation, "--help")
        run(command)
        run(command, "no-such-operation")

    # Refusals before any connection: settings that are missing, or a request refused offline.
    run("config", "check", "--role", "curated-read", "--no-legacy")
    run("config", "check", "--role", "raw-mirror-read", "--no-legacy")
    run("config", "check", "--names", "EXAMPLE_SETTING")
    run("config", "files")
    run("config", "roles")
    run("gcp", "check")
    run("bigquery", "inspect")
    run("firestore", "inspect")
    run("mongodb", "check")
    run("mongodb", "tier")
    run("mongodb", "access", "grant", "--ip", "8.8.8.8")
    run("mongodb", "access", "grant", "--ip", "192.0.2.10")
    run("mongodb", "access", "grant", "--ip", "192.0.2.0/24")
    run("motherduck", "check")
    run("motherduck", "query", "--sql", "SELECT 1", "--policy", "remote")
    run("tidb", "check", "--role", "reader")
    run("tidb", "check", "--role", "writer")
    run("tidb", "identities")
    run("partitioned-data", "list", "--backend", "r2")

    # A pinned table: the generic Silver batch, archived locally and loaded into a cache.
    inputs = modules.batch(scratch / "batch")
    named = dict(zip(inputs[::2], inputs[1::2], strict=True))
    archive, cache = scratch / "archive", scratch / "cache"
    run(
        "research-data",
        "archive-generic",
        *inputs,
        "--backend",
        "local",
        "--archive-root",
        str(archive),
        "--apply",
    )
    listing = ("--archive-root", str(archive), "--cache-root", str(scratch / "listed"))
    (entry,) = run("research-data", "list", "--backend", "local", *listing)["stdout"]["datasets"]
    catalog, parquet = entry["catalog_sha256"], entry["parquet_sha256"]
    run(
        "research-data",
        "load",
        "--backend",
        "local",
        "--archive-root",
        str(archive),
        "--cache-root",
        str(cache),
        "--dataset-id",
        DATASET,
        "--catalog-sha256",
        catalog,
        "--parquet-sha256",
        parquet,
    )
    pins = ("--dataset", DATASET, "--catalog", catalog, "--parquet", parquet)
    cached = (*pins, "--cache-root", str(cache))

    # The provider commands resolve it through the lakehouse's resolver.
    run("tidb", "publish", *cached)
    run("mongodb", "publish", *cached)
    run("tidb", "verify", *cached)
    run("tidb", "tiflash", *cached)
    run("mongodb", "reconcile", *cached)
    run("motherduck", "publish", *cached)
    run("bigquery", "publish", *cached)
    run("firestore", "publish", *cached)
    run("tidb", "publish", *pins, "--cache-root", str(scratch / "empty"))
    run("tidb", "publish", "--dataset", DATASET, "--catalog", "0" * 64, "--parquet", parquet)
    run("mongodb", "publish", *pins, "--backend", "r2", "--cache-root", str(scratch / "empty"))
    query = ("--sql", "SELECT year, value FROM source ORDER BY year", *cached)
    run("motherduck", "query", *query)
    run("motherduck", "query", *query, "--policy", "remote")
    # ... and query --parquet-out writes through the lakehouse's verified Parquet export.
    run("motherduck", "query", *query, "--parquet-out", str(scratch / "export" / "result.parquet"))
    run("motherduck", "query", *query, "--parquet-out", str(scratch / "export" / "result.parquet"))

    # The default cache a provider command passes to the resolver, which the lab sets.
    roots: list[str] = []

    def record(
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Any,
        root: Path | None,
    ) -> Any:
        roots.append("/".join(cache_root.parts[cache_root.parts.index(".cache") :]))
        raise PublicationError("recorded")

    previous = modules.support.install_source_resolver(record)
    try:
        run("tidb", "publish", *pins)
    finally:
        modules.support.install_source_resolver(previous)
    results["default cache root"] = roots

    # The lakehouse commands, on the batch's pinned inputs.
    registry = ["--manifest", named["--inventory-manifest"], "--catalog"]
    registry += [named["--registry-catalog"], "--commit", named["--registry-commit"]]
    curate = ["--recipe", named["--recipe"], *registry]
    run("generic-curate", *curate, "--plan")
    run("generic-curate", *curate, "--plan", "--r2-bucket", "example-bucket")
    run(
        "generic-curate",
        *curate,
        "--output-root",
        str(scratch / "curated"),
        "--backend",
        "r2",
        "--cache-root",
        str(scratch / "empty"),
    )
    run("generic-curate", "--recipe", str(scratch / "missing.json"), *registry, "--plan")
    run("raw-inventory", *registry)
    run("raw-inventory", "--manifest", str(scratch / "missing.json"), *registry[2:])
    run("raw-data", "--sha256", "0" * 64, "--size-bytes", "1", "--cache-root", str(cache))
    run(
        "raw-data",
        "--sha256",
        "0" * 64,
        "--size-bytes",
        "1",
        "--backend",
        "r2",
        "--cache-root",
        str(scratch / "empty"),
    )
    run("raw-data", "--sha256", "0" * 64, "--workspace", str(scratch / "workspace"))
    run("raw-data", "--contract", str(scratch / "missing.json"), "--workspace", str(scratch))
    run("partitioned-data", "list", "--cache-root", str(scratch / "empty"))
    run("partitioned-data", "archive", "--backend", "local", "--apply")
    return results


# Frozen values.

EXPECTED: dict[str, Any] = {
    "bigquery": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab bigquery [-h] "
            "{inspect,query-plan,query,publish,verify,publications} ... data-platform-lab "
            "bigquery: error: the following arguments are required: command"
        ),
        "stdout": "",
    },
    "bigquery --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery [-h] "
            "{inspect,query-plan,query,publish,verify,publications} ... positional arguments: "
            "{inspect,query-plan,query,publish,verify,publications} inspect Dataset metadata, "
            "tables and schemas. query-plan Dry run: statement type and byte estimate. query "
            "Run one read-only SELECT under the byte ceiling. publish Plan, or with --apply "
            "load, verify and accept, one pinned table. verify Re-verify an accepted "
            "publication (read-only). publications Accepted publications and whether each table "
            "still exists. options: -h, --help show this help message and exit"
        ),
    },
    "bigquery inspect": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "BigQuery settings are incomplete, invalid or conflicting.",
            "invalid": [],
            "missing": [
                "GOOGLE_CLOUD_PROJECT",
                "GOOGLE_CLOUD_PROJECT_NUMBER",
                "BIGQUERY_DATASET",
                "BIGQUERY_LOCATION",
            ],
            "status": "failed",
        },
    },
    "bigquery inspect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery inspect [-h] [--schemas] [--output OUTPUT] "
            "options: -h, --help show this help message and exit --schemas Include each table's "
            "columns. --output OUTPUT"
        ),
    },
    "bigquery no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab bigquery [-h] "
            "{inspect,query-plan,query,publish,verify,publications} ... data-platform-lab "
            "bigquery: error: argument command: invalid choice: 'no-such-operation' (choose "
            "from inspect, query-plan, query, publish, verify, publications)"
        ),
        "stdout": "",
    },
    "bigquery publications --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery publications [-h] [--output OUTPUT] options: -h, "
            "--help show this help message and exit --output OUTPUT"
        ),
    },
    (
        "bigquery publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "BigQuery settings are incomplete, invalid or conflicting.",
            "invalid": [],
            "missing": [
                "GOOGLE_CLOUD_PROJECT",
                "GOOGLE_CLOUD_PROJECT_NUMBER",
                "BIGQUERY_DATASET",
                "BIGQUERY_LOCATION",
            ],
            "status": "failed",
        },
    },
    "bigquery publish --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery publish [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--apply] "
            "[--essential] [--receipt RECEIPT] options: -h, --help show this help message and "
            "exit --dataset DATASET e.g. gdp-resilience.wdi_observations --catalog CATALOG "
            "Catalogue SHA-256 (exact pin). --parquet PARQUET Parquet SHA-256 (exact pin). "
            "--backend {r2,cache} --cache-root CACHE_ROOT --apply Write. Without it, print the "
            "plan (no credentials). --essential Allowed at 95% of a quota (still not above). "
            "--receipt RECEIPT"
        ),
    },
    "bigquery query --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery query [-h] --sql SQL [--params PARAMS] "
            "[--max-rows MAX_ROWS] [--output OUTPUT] options: -h, --help show this help message "
            "and exit --sql SQL --params PARAMS JSON array (?) or object (@name) of scalar "
            "values. --max-rows MAX_ROWS --output OUTPUT"
        ),
    },
    "bigquery query-plan --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery query-plan [-h] --sql SQL [--params PARAMS] "
            "options: -h, --help show this help message and exit --sql SQL --params PARAMS JSON "
            "array (?) or object (@name) of scalar values."
        ),
    },
    "bigquery verify --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab bigquery verify [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--output "
            "OUTPUT] options: -h, --help show this help message and exit --dataset DATASET e.g. "
            "gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 (exact pin). "
            "--parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} --cache-root "
            "CACHE_ROOT --output OUTPUT"
        ),
    },
    "config": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab config [-h] {files,check,roles,providers,quota} ... "
            "data-platform-lab config: error: the following arguments are required: operation"
        ),
        "stdout": "",
    },
    "config --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config [-h] {files,check,roles,providers,quota} ... "
            "positional arguments: {files,check,roles,providers,quota} files Show which "
            "environment files define which names. check Validate the settings one operation "
            "needs. roles List object-storage roles and their setting names. providers List "
            "providers and capability evidence. quota Compare documented quotas with "
            "measurements. options: -h, --help show this help message and exit"
        ),
    },
    "config check --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config check [-h] (--role "
            "{raw-mirror-read,curated-read,curated-publish} | --names NAME [NAME ...]) "
            "[--provider PROVIDER] [--bucket BUCKET] [--endpoint ENDPOINT] [--no-legacy] "
            "[--require-least-privilege] options: -h, --help show this help message and exit "
            "--role {raw-mirror-read,curated-read,curated-publish} --names NAME [NAME ...] "
            "--provider PROVIDER --bucket BUCKET --endpoint ENDPOINT --no-legacy Reject AWS_* "
            "credentials and DPL_S3_* locations (hosted workflows). --require-least-privilege "
            "Fail when a role would fall back to broader credentials."
        ),
    },
    "config check --names EXAMPLE_SETTING": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Required settings are missing.",
            "invalid": [],
            "missing": ["EXAMPLE_SETTING"],
            "status": "invalid",
        },
    },
    "config check --role curated-read --no-legacy": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Object storage role curated-read is not usable.",
            "invalid": [],
            "missing": [
                "DPL_CURATED_BUCKET",
                "DPL_CURATED_ENDPOINT",
                "DPL_CURATED_READ_ACCESS_KEY_ID",
                "DPL_CURATED_READ_SECRET_ACCESS_KEY",
            ],
            "status": "invalid",
        },
    },
    "config check --role raw-mirror-read --no-legacy": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Object storage role raw-mirror-read is not usable.",
            "invalid": [],
            "missing": [
                "DPL_MIRROR_BUCKET",
                "DPL_MIRROR_ENDPOINT",
                "DPL_MIRROR_ACCESS_KEY_ID",
                "DPL_MIRROR_SECRET_ACCESS_KEY",
            ],
            "status": "invalid",
        },
    },
    "config files": {"status": 0, "stderr": "", "stdout": {"files": {}, "root": None}},
    "config files --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config files [-h] [--provider PROVIDER] options: -h, "
            "--help show this help message and exit --provider PROVIDER e.g. r2, neon, tidb"
        ),
    },
    "config no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab config [-h] {files,check,roles,providers,quota} ... "
            "data-platform-lab config: error: argument operation: invalid choice: "
            "'no-such-operation' (choose from files, check, roles, providers, quota)"
        ),
        "stdout": "",
    },
    "config providers --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config providers [-h] [--capability "
            "{object-storage,relational-sql,transactions,distributed-transactions,"
            "columnar-analytics,json-documents,vector-storage,vector-similarity,vector-index,"
            "full-text-search,document-store,change-streams,hybrid-execution,iceberg-tables,"
            "ducklake-tables,event-broker}] "
            "options: -h, --help show this help message and exit --capability "
            "{object-storage,relational-sql,transactions,distributed-transactions,"
            "columnar-analytics,json-documents,vector-storage,vector-similarity,vector-index,"
            "full-text-search,document-store,change-streams,hybrid-execution,iceberg-tables,"
            "ducklake-tables,event-broker}"
        ),
    },
    "config quota --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config quota [-h] [--measurements MEASUREMENTS] "
            "[--provider "
            "{biglake,bigquery,cloudflare-r2,firestore,gcs,mongodb,mongodb-atlas,motherduck,"
            "neon,pubsub,tidb-starter}] "
            "options: -h, --help show this help message and exit --measurements MEASUREMENTS "
            "--provider "
            "{biglake,bigquery,cloudflare-r2,firestore,gcs,mongodb,mongodb-atlas,motherduck,"
            "neon,pubsub,tidb-starter}"
        ),
    },
    "config roles": {
        "status": 0,
        "stderr": "",
        "stdout": {
            "roles": [
                {
                    "cloudflare_token": "Object Read only, scoped to the bucket",
                    "credential_order": [
                        ["DPL_MIRROR_ACCESS_KEY_ID", "DPL_MIRROR_SECRET_ACCESS_KEY"],
                    ],
                    "endpoint_alternative": "R2_ACCOUNT_ID",
                    "key_prefix": "",
                    "legacy_locations": [],
                    "purpose": "Read pinned raw objects from the registry's private R2 mirror.",
                    "required": [
                        "DPL_MIRROR_BUCKET",
                        "DPL_MIRROR_ENDPOINT",
                        "DPL_MIRROR_ACCESS_KEY_ID",
                        "DPL_MIRROR_SECRET_ACCESS_KEY",
                    ],
                    "role": "raw-mirror-read",
                    "writes": False,
                },
                {
                    "cloudflare_token": "Object Read only, scoped to the bucket",
                    "credential_order": [
                        ["DPL_CURATED_READ_ACCESS_KEY_ID", "DPL_CURATED_READ_SECRET_ACCESS_KEY"],
                        ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
                    ],
                    "endpoint_alternative": "R2_ACCOUNT_ID",
                    "key_prefix": "research/curated",
                    "legacy_locations": ["DPL_S3_BUCKET", "DPL_S3_ENDPOINT_URL"],
                    "purpose": (
                        "Resolve published Silver/Gold Parquet from the curated research archive."
                    ),
                    "required": [
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "role": "curated-read",
                    "writes": False,
                },
                {
                    "cloudflare_token": "Object Read & Write, scoped to the bucket",
                    "credential_order": [
                        ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
                    ],
                    "endpoint_alternative": "R2_ACCOUNT_ID",
                    "key_prefix": "research/curated",
                    "legacy_locations": ["DPL_S3_BUCKET", "DPL_S3_ENDPOINT_URL"],
                    "purpose": (
                        "Publish accepted Silver/Gold Parquet and catalogues to the curated "
                        "archive."
                    ),
                    "required": [
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_ACCESS_KEY_ID",
                        "DPL_CURATED_SECRET_ACCESS_KEY",
                    ],
                    "role": "curated-publish",
                    "writes": True,
                },
            ],
        },
    },
    "config roles --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config roles [-h] options: -h, --help show this help "
            "message and exit"
        ),
    },
    "default cache root": [".cache/data-platform-lab/research"],
    "firestore": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab firestore [-h] {inspect,query,publish,verify} ... "
            "data-platform-lab firestore: error: the following arguments are required: command"
        ),
        "stdout": "",
    },
    "firestore --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab firestore [-h] {inspect,query,publish,verify} ... "
            "positional arguments: {inspect,query,publish,verify} inspect Database metadata, "
            "collections, publications. query One bounded, filtered, ordered page. publish "
            "Plan, or with --apply write, verify and accept, one pinned table. verify Re-verify "
            "an accepted publication (read-only). options: -h, --help show this help message "
            "and exit"
        ),
    },
    "firestore inspect": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Firestore settings are incomplete or invalid.",
            "invalid": [],
            "missing": [
                "GOOGLE_CLOUD_PROJECT",
                "GOOGLE_CLOUD_PROJECT_NUMBER",
                "FIRESTORE_LOCATION",
            ],
            "status": "failed",
        },
    },
    "firestore inspect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab firestore inspect [-h] [--counts] [--output OUTPUT] "
            "options: -h, --help show this help message and exit --counts Count documents per "
            "collection (one read per 1,000 index entries each). --output OUTPUT"
        ),
    },
    "firestore no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab firestore [-h] {inspect,query,publish,verify} ... "
            "data-platform-lab firestore: error: argument command: invalid choice: "
            "'no-such-operation' (choose from inspect, query, publish, verify)"
        ),
        "stdout": "",
    },
    (
        "firestore publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Firestore settings are incomplete or invalid.",
            "invalid": [],
            "missing": [
                "GOOGLE_CLOUD_PROJECT",
                "GOOGLE_CLOUD_PROJECT_NUMBER",
                "FIRESTORE_LOCATION",
            ],
            "status": "failed",
        },
    },
    "firestore publish --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab firestore publish [-h] --dataset DATASET --catalog "
            "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] "
            "[--apply] [--essential] [--receipt RECEIPT] [--batch-size BATCH_SIZE] options: -h, "
            "--help show this help message and exit --dataset DATASET e.g. "
            "gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 (exact pin). "
            "--parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} --cache-root "
            "CACHE_ROOT --apply Write. Without it, print the plan (no credentials). --essential "
            "Allowed at 95% of a quota (still not above). --receipt RECEIPT --batch-size "
            "BATCH_SIZE"
        ),
    },
    "firestore query --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab firestore query [-h] --collection COLLECTION [--where "
            "FIELD OP JSON] [--order-by ORDER_BY] [--descending] [--limit LIMIT] [--after "
            "AFTER] [--output OUTPUT] options: -h, --help show this help message and exit "
            "--collection COLLECTION --where FIELD OP JSON --order-by ORDER_BY --descending "
            "--limit LIMIT --after AFTER The last document ID of the previous page. --output "
            "OUTPUT"
        ),
    },
    "firestore verify --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab firestore verify [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--output "
            "OUTPUT] options: -h, --help show this help message and exit --dataset DATASET e.g. "
            "gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 (exact pin). "
            "--parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} --cache-root "
            "CACHE_ROOT --output OUTPUT"
        ),
    },
    "gcp": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ... "
            "data-platform-lab gcp: error: the following arguments are required: command"
        ),
        "stdout": "",
    },
    "gcp --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ... "
            "positional arguments: {check,auth,health,capabilities,quota} check Validate "
            "settings; no credentials, no network. auth Load ADC, refresh it, and read project "
            "and billing. health Read-only health of BigQuery and Firestore. capabilities "
            "Documented versus verified capabilities. quota Free-tier consumption with its "
            "basis. options: -h, --help show this help message and exit"
        ),
    },
    "gcp auth --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab gcp auth [-h] options: -h, --help show this help message "
            "and exit"
        ),
    },
    "gcp capabilities --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab gcp capabilities [-h] [--service "
            "{bigquery,firestore,all}] [--write-probes] [--output OUTPUT] options: -h, --help "
            "show this help message and exit --service {bigquery,firestore,all} --write-probes "
            "Also write, page, transact and delete three Firestore probe documents. --output "
            "OUTPUT"
        ),
    },
    "gcp check": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Google Cloud project settings are incomplete or invalid.",
            "invalid": [],
            "missing": ["GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_PROJECT_NUMBER"],
            "status": "failed",
        },
    },
    "gcp check --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab gcp check [-h] options: -h, --help show this help message "
            "and exit"
        ),
    },
    "gcp health --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab gcp health [-h] [--service {bigquery,firestore,all}] "
            "[--output OUTPUT] options: -h, --help show this help message and exit --service "
            "{bigquery,firestore,all} --output OUTPUT"
        ),
    },
    "gcp no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ... "
            "data-platform-lab gcp: error: argument command: invalid choice: "
            "'no-such-operation' (choose from check, auth, health, capabilities, quota)"
        ),
        "stdout": "",
    },
    "gcp quota --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab gcp quota [-h] [--output OUTPUT] options: -h, --help show "
            "this help message and exit --output OUTPUT"
        ),
    },
    "generic-curate": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST "
            "--catalog CATALOG --commit COMMIT [--output-root OUTPUT_ROOT] [--plan] [--backend "
            "{offline,r2}] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint "
            "R2_ENDPOINT] data-platform-lab generic-curate: error: the following arguments are "
            "required: --recipe, --manifest, --catalog, --commit"
        ),
        "stdout": "",
    },
    "generic-curate --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST "
            "--catalog CATALOG --commit COMMIT [--output-root OUTPUT_ROOT] [--plan] [--backend "
            "{offline,r2}] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint "
            "R2_ENDPOINT] options: -h, --help show this help message and exit --recipe RECIPE "
            "--manifest MANIFEST --catalog CATALOG --commit COMMIT --output-root OUTPUT_ROOT "
            "--plan --backend {offline,r2} --cache-root CACHE_ROOT --r2-bucket R2_BUCKET "
            "--r2-endpoint R2_ENDPOINT"
        ),
    },
    (
        "generic-curate --recipe <scratch>/batch/recipe.json --manifest "
        "<scratch>/batch/inventory.json --catalog <scratch>/batch/catalog.json --commit "
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --output-root <scratch>/curated --backend r2 "
        "--cache-root <scratch>/empty"
    ): {
        "status": 2,
        "stderr": (
            "Object storage role raw-mirror-read is not usable.; missing: DPL_MIRROR_BUCKET, "
            "DPL_MIRROR_ENDPOINT, DPL_MIRROR_ACCESS_KEY_ID, DPL_MIRROR_SECRET_ACCESS_KEY\n"
        ),
        "stdout": "",
    },
    (
        "generic-curate --recipe <scratch>/batch/recipe.json --manifest "
        "<scratch>/batch/inventory.json --catalog <scratch>/batch/catalog.json --commit "
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --plan"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "recipe_sha256": "78c3731799efa5adba8650fa89cb9e8b05eccda6760c4ed160bf68d0328b9c8d",
            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "tables": ["example.observations"],
            "writes": False,
        },
    },
    (
        "generic-curate --recipe <scratch>/batch/recipe.json --manifest "
        "<scratch>/batch/inventory.json --catalog <scratch>/batch/catalog.json --commit "
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --plan --r2-bucket example-bucket"
    ): {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST "
            "--catalog CATALOG --commit COMMIT [--output-root OUTPUT_ROOT] [--plan] [--backend "
            "{offline,r2}] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint "
            "R2_ENDPOINT] data-platform-lab generic-curate: error: R2 location settings require "
            "--backend r2."
        ),
        "stdout": "",
    },
    (
        "generic-curate --recipe <scratch>/missing.json --manifest "
        "<scratch>/batch/inventory.json --catalog <scratch>/batch/catalog.json --commit "
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --plan"
    ): {
        "status": 1,
        "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
        "stdout": "",
    },
    "generic-curate no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST "
            "--catalog CATALOG --commit COMMIT [--output-root OUTPUT_ROOT] [--plan] [--backend "
            "{offline,r2}] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint "
            "R2_ENDPOINT] data-platform-lab generic-curate: error: the following arguments are "
            "required: --recipe, --manifest, --catalog, --commit"
        ),
        "stdout": "",
    },
    "mongodb": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab mongodb [-h] "
            "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} ... "
            "data-platform-lab mongodb: error: the following arguments are required: command"
        ),
        "stdout": "",
    },
    "mongodb --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb [-h] "
            "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} ... "
            "positional arguments: "
            "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} check "
            "Validate settings; no connection. connect Connect and report value-free facts. "
            "tier Read the cluster tier through the Atlas API. access Temporary network access "
            "for one address. capabilities Documented versus verified capabilities. inspect "
            "Collections, sizes, indexes and publications. quota Measure what a login can "
            "observe and assess it. publish Preview or publish one pinned Parquet table. "
            "reconcile Re-verify an accepted publication (read-only). options: -h, --help show "
            "this help message and exit"
        ),
    },
    "mongodb access --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb access [-h] --ip IP [--minutes MINUTES] "
            "{grant,revoke} positional arguments: {grant,revoke} options: -h, --help show this "
            "help message and exit --ip IP One public IP address (no CIDR). --minutes MINUTES"
        ),
    },
    "mongodb access grant --ip 192.0.2.0/24": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "The runner address must be a single IP address.",
            "invalid": ["--ip"],
            "missing": [],
            "status": "failed",
        },
    },
    "mongodb access grant --ip 192.0.2.10": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "The runner address must be a public address.",
            "invalid": ["--ip"],
            "missing": [],
            "status": "failed",
        },
    },
    "mongodb access grant --ip 8.8.8.8": {
        "status": 4,
        "stderr": "",
        "stdout": {
            "error": (
                "The Atlas Administration API is not configured: set MONGODB_ATLAS_PROJECT_ID, "
                "MONGODB_ATLAS_CLIENT_ID and MONGODB_ATLAS_CLIENT_SECRET."
            ),
            "status": "failed",
        },
    },
    "mongodb capabilities --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb capabilities [-h] [--search] [--wait-seconds "
            "WAIT_SECONDS] [--output OUTPUT] options: -h, --help show this help message and "
            "exit --search Also probe Atlas Search. --wait-seconds WAIT_SECONDS --output OUTPUT"
        ),
    },
    "mongodb check": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "invalid": [],
            "missing": [
                "MONGODB_HOST",
                "MONGODB_USERNAME",
                "MONGODB_PASSWORD",
                "MONGODB_DATABASE",
            ],
            "status": "failed",
        },
    },
    "mongodb check --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb check [-h] options: -h, --help show this help "
            "message and exit"
        ),
    },
    "mongodb connect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb connect [-h] options: -h, --help show this help "
            "message and exit"
        ),
    },
    "mongodb inspect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb inspect [-h] [--output OUTPUT] options: -h, "
            "--help show this help message and exit --output OUTPUT"
        ),
    },
    "mongodb no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab mongodb [-h] "
            "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} ... "
            "data-platform-lab mongodb: error: argument command: invalid choice: "
            "'no-such-operation' (choose from check, connect, tier, access, capabilities, "
            "inspect, quota, publish, reconcile)"
        ),
        "stdout": "",
    },
    (
        "mongodb publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --backend r2 --cache-root <scratch>/empty"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "Object storage role curated-read is not usable.",
            "invalid": [],
            "missing": [
                "DPL_CURATED_BUCKET",
                "DPL_CURATED_ENDPOINT",
                "DPL_CURATED_READ_ACCESS_KEY_ID",
                "DPL_CURATED_READ_SECRET_ACCESS_KEY",
            ],
            "status": "failed",
        },
    },
    (
        "mongodb publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "plan": {
                "catalog_sha256": (
                    "11bdf5f1a0b0f1b16c20e81b6437c8dba047c2946dc7e9de29ba958e4b31cb9e"
                ),
                "collection": "observations__837de8b1d4da",
                "content_sha256": (
                    "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                ),
                "contract_version": 1,
                "dataset_id": "example.observations",
                "documents": 2,
                "example_id": "[2020]",
                "key": ["year"],
                "parquet_sha256": (
                    "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95"
                ),
            },
            "status": "preview",
        },
    },
    "mongodb publish --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb publish [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--apply] "
            "[--essential] [--batch-size BATCH_SIZE] [--receipt RECEIPT] options: -h, --help "
            "show this help message and exit --dataset DATASET e.g. "
            "gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 (exact pin). "
            "--parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} --cache-root "
            "CACHE_ROOT --apply --essential --batch-size BATCH_SIZE --receipt RECEIPT"
        ),
    },
    "mongodb quota --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb quota [-h] [--output OUTPUT] options: -h, --help "
            "show this help message and exit --output OUTPUT"
        ),
    },
    (
        "mongodb reconcile --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "invalid": [],
            "missing": [
                "MONGODB_HOST",
                "MONGODB_USERNAME",
                "MONGODB_PASSWORD",
                "MONGODB_DATABASE",
            ],
            "status": "failed",
        },
    },
    "mongodb reconcile --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb reconcile [-h] --dataset DATASET --catalog "
            "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] "
            "[--output OUTPUT] options: -h, --help show this help message and exit --dataset "
            "DATASET e.g. gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 "
            "(exact pin). --parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} "
            "--cache-root CACHE_ROOT --output OUTPUT"
        ),
    },
    "mongodb tier": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "invalid": [],
            "missing": [
                "MONGODB_HOST",
                "MONGODB_USERNAME",
                "MONGODB_PASSWORD",
                "MONGODB_DATABASE",
            ],
            "status": "failed",
        },
    },
    "mongodb tier --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab mongodb tier [-h] options: -h, --help show this help "
            "message and exit"
        ),
    },
    "motherduck": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab motherduck [-h] "
            "{check,connect,capabilities,inspect,quota,publish,reconcile,compare,query} ... "
            "data-platform-lab motherduck: error: the following arguments are required: command"
        ),
        "stdout": "",
    },
    "motherduck --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck [-h] "
            "{check,connect,capabilities,inspect,quota,publish,reconcile,compare,query} ... "
            "positional arguments: "
            "{check,connect,capabilities,inspect,quota,publish,reconcile,compare,query} check "
            "Validate settings; no connection. connect Connect (SaaS mode) and report the "
            "account. capabilities Documented versus verified capabilities. inspect Tables and "
            "accepted publications. quota Lite consumption that SQL exposes. publish Preview or "
            "publish one pinned Parquet table. reconcile Re-reconcile an accepted table "
            "(read-only). compare Run one aggregate under each policy. query Run one read-only "
            "SELECT under an explicit policy. options: -h, --help show this help message and "
            "exit"
        ),
    },
    "motherduck capabilities --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck capabilities [-h] [--output OUTPUT] options: "
            "-h, --help show this help message and exit --output OUTPUT"
        ),
    },
    "motherduck check": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "invalid": [],
            "missing": ["MOTHERDUCK_TOKEN", "MOTHERDUCK_DATABASE"],
            "status": "failed",
        },
    },
    "motherduck check --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck check [-h] options: -h, --help show this help "
            "message and exit"
        ),
    },
    "motherduck compare --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck compare [-h] --dataset DATASET --catalog "
            "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] "
            "[--output OUTPUT] options: -h, --help show this help message and exit --dataset "
            "DATASET e.g. gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 "
            "(exact pin). --parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} "
            "--cache-root CACHE_ROOT --output OUTPUT"
        ),
    },
    "motherduck connect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck connect [-h] [--create-database] options: -h, "
            "--help show this help message and exit --create-database Create the database if it "
            "is missing."
        ),
    },
    "motherduck inspect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck inspect [-h] [--output OUTPUT] options: -h, "
            "--help show this help message and exit --output OUTPUT"
        ),
    },
    "motherduck no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab motherduck [-h] "
            "{check,connect,capabilities,inspect,quota,publish,reconcile,compare,query} ... "
            "data-platform-lab motherduck: error: argument command: invalid choice: "
            "'no-such-operation' (choose from check, connect, capabilities, inspect, quota, "
            "publish, reconcile, compare, query)"
        ),
        "stdout": "",
    },
    (
        "motherduck publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "The MotherDuck target is incomplete or invalid.",
            "invalid": [],
            "missing": ["MOTHERDUCK_DATABASE"],
            "status": "failed",
        },
    },
    "motherduck publish --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck publish [-h] --dataset DATASET --catalog "
            "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] "
            "[--apply] [--essential] [--receipt RECEIPT] options: -h, --help show this help "
            "message and exit --dataset DATASET e.g. gdp-resilience.wdi_observations --catalog "
            "CATALOG Catalogue SHA-256 (exact pin). --parquet PARQUET Parquet SHA-256 (exact "
            "pin). --backend {r2,cache} --cache-root CACHE_ROOT --apply --essential --receipt "
            "RECEIPT"
        ),
    },
    "motherduck query --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck query [-h] --sql SQL [--params PARAMS] "
            "[--policy {local,remote,hybrid}] [--max-rows MAX_ROWS] [--explain] [--parquet-out "
            "PARQUET_OUT] [--accepted DATASET_ID] [--dataset DATASET] [--catalog CATALOG] "
            "[--parquet PARQUET] [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--output "
            "OUTPUT] options: -h, --help show this help message and exit --sql SQL --params "
            "PARAMS JSON array of parameters for ? markers. --policy {local,remote,hybrid} "
            "--max-rows MAX_ROWS Rows printed (1-10000). --explain Report where operators run. "
            "--parquet-out PARQUET_OUT Write the full result as verified Parquet. --accepted "
            "DATASET_ID Replace {accepted} with its accepted table. --dataset DATASET Pinned "
            "source, registered locally as 'source'. --catalog CATALOG --parquet PARQUET "
            "--backend {r2,cache} --cache-root CACHE_ROOT --output OUTPUT"
        ),
    },
    "motherduck query --sql SELECT 1 --policy remote": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "invalid": [],
            "missing": ["MOTHERDUCK_TOKEN", "MOTHERDUCK_DATABASE"],
            "status": "failed",
        },
    },
    (
        "motherduck query --sql SELECT year, value FROM source ORDER BY year --dataset "
        "example.observations --catalog 11bdf5f1... --parquet 837de8b1... --cache-root "
        "<scratch>/cache"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "policy": "local",
            "rows": [[2020, 1.5], [2021, None]],
            "rows_returned": 2,
            "source": {
                "dataset_id": "example.observations",
                "parquet_sha256": (
                    "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95"
                ),
                "rows": 2,
                "view": "source",
            },
            "status": "queried",
            "truncated": False,
        },
    },
    (
        "motherduck query --sql SELECT year, value FROM source ORDER BY year --dataset "
        "example.observations --catalog 11bdf5f1... --parquet 837de8b1... --cache-root "
        "<scratch>/cache --parquet-out <scratch>/export/result.parquet"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "parquet": {
                "columns": ["year", "value"],
                "content_sha256": (
                    "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                ),
                "file_sha256": "6def5e688b3ba48951821650becee9c487d83d3df2f549ba5c79679c76d07c7e",
                "path": "<scratch>/export/result.parquet",
                "rows": 2,
                "verified": True,
            },
            "policy": "local",
            "rows": [[2020, 1.5], [2021, None]],
            "rows_returned": 2,
            "source": {
                "dataset_id": "example.observations",
                "parquet_sha256": (
                    "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95"
                ),
                "rows": 2,
                "view": "source",
            },
            "status": "queried",
            "truncated": False,
        },
    },
    (
        "motherduck query --sql SELECT year, value FROM source ORDER BY year --dataset "
        "example.observations --catalog 11bdf5f1... --parquet 837de8b1... --cache-root "
        "<scratch>/cache --parquet-out <scratch>/export/result.parquet (again)"
    ): {
        "status": 4,
        "stderr": "",
        "stdout": {
            "error": "The Parquet target already exists; it is never overwritten.",
            "status": "failed",
        },
    },
    (
        "motherduck query --sql SELECT year, value FROM source ORDER BY year --dataset "
        "example.observations --catalog 11bdf5f1... --parquet 837de8b1... --cache-root "
        "<scratch>/cache --policy remote"
    ): {
        "status": 4,
        "stderr": "",
        "stdout": {
            "error": "The remote policy cannot read local data; choose local or hybrid.",
            "status": "failed",
        },
    },
    "motherduck quota --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck quota [-h] [--output OUTPUT] options: -h, "
            "--help show this help message and exit --output OUTPUT"
        ),
    },
    "motherduck reconcile --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab motherduck reconcile [-h] --dataset DATASET --catalog "
            "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] "
            "[--output OUTPUT] options: -h, --help show this help message and exit --dataset "
            "DATASET e.g. gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 "
            "(exact pin). --parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} "
            "--cache-root CACHE_ROOT --output OUTPUT"
        ),
    },
    "partitioned-data": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}] "
            "[--archive-root ARCHIVE_ROOT] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] "
            "[--r2-endpoint R2_ENDPOINT] [--work-root WORK_ROOT] [--curation-manifest-sha256 "
            "CURATION_MANIFEST_SHA256] [--recipe RECIPE] [--inventory-manifest "
            "INVENTORY_MANIFEST] [--registry-catalog REGISTRY_CATALOG] [--registry-commit "
            "REGISTRY_COMMIT] [--partition TABLE=COLUMN] [--rows-per-shard ROWS_PER_SHARD] "
            "[--max-shard-bytes MAX_SHARD_BYTES] [--scratch-root SCRATCH_ROOT] [--query QUERY] "
            "[--dataset-id DATASET_ID] [--catalog-sha256 CATALOG_SHA256] "
            "[--partition-set-sha256 PARTITION_SET_SHA256] [--partition-value PARTITION_VALUE] "
            "[--apply] {archive,list,search,load} data-platform-lab partitioned-data: error: "
            "the following arguments are required: operation"
        ),
        "stdout": "",
    },
    "partitioned-data --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}] "
            "[--archive-root ARCHIVE_ROOT] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] "
            "[--r2-endpoint R2_ENDPOINT] [--work-root WORK_ROOT] [--curation-manifest-sha256 "
            "CURATION_MANIFEST_SHA256] [--recipe RECIPE] [--inventory-manifest "
            "INVENTORY_MANIFEST] [--registry-catalog REGISTRY_CATALOG] [--registry-commit "
            "REGISTRY_COMMIT] [--partition TABLE=COLUMN] [--rows-per-shard ROWS_PER_SHARD] "
            "[--max-shard-bytes MAX_SHARD_BYTES] [--scratch-root SCRATCH_ROOT] [--query QUERY] "
            "[--dataset-id DATASET_ID] [--catalog-sha256 CATALOG_SHA256] "
            "[--partition-set-sha256 PARTITION_SET_SHA256] [--partition-value PARTITION_VALUE] "
            "[--apply] {archive,list,search,load} positional arguments: "
            "{archive,list,search,load} options: -h, --help show this help message and exit "
            "--backend {offline,local,r2} --archive-root ARCHIVE_ROOT --cache-root CACHE_ROOT "
            "--r2-bucket R2_BUCKET --r2-endpoint R2_ENDPOINT --work-root WORK_ROOT "
            "--curation-manifest-sha256 CURATION_MANIFEST_SHA256 --recipe RECIPE "
            "--inventory-manifest INVENTORY_MANIFEST --registry-catalog REGISTRY_CATALOG "
            "--registry-commit REGISTRY_COMMIT --partition TABLE=COLUMN --rows-per-shard "
            "ROWS_PER_SHARD --max-shard-bytes MAX_SHARD_BYTES --scratch-root SCRATCH_ROOT "
            "--query QUERY --dataset-id DATASET_ID --catalog-sha256 CATALOG_SHA256 "
            "--partition-set-sha256 PARTITION_SET_SHA256 --partition-value PARTITION_VALUE "
            "--apply"
        ),
    },
    "partitioned-data archive --backend local --apply": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}] "
            "[--archive-root ARCHIVE_ROOT] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] "
            "[--r2-endpoint R2_ENDPOINT] [--work-root WORK_ROOT] [--curation-manifest-sha256 "
            "CURATION_MANIFEST_SHA256] [--recipe RECIPE] [--inventory-manifest "
            "INVENTORY_MANIFEST] [--registry-catalog REGISTRY_CATALOG] [--registry-commit "
            "REGISTRY_COMMIT] [--partition TABLE=COLUMN] [--rows-per-shard ROWS_PER_SHARD] "
            "[--max-shard-bytes MAX_SHARD_BYTES] [--scratch-root SCRATCH_ROOT] [--query QUERY] "
            "[--dataset-id DATASET_ID] [--catalog-sha256 CATALOG_SHA256] "
            "[--partition-set-sha256 PARTITION_SET_SHA256] [--partition-value PARTITION_VALUE] "
            "[--apply] {archive,list,search,load} data-platform-lab partitioned-data: error: "
            "Select the exact verified Silver batch and partition columns."
        ),
        "stdout": "",
    },
    "partitioned-data list --backend r2": {
        "status": 2,
        "stderr": (
            "Object storage role curated-read is not usable.; missing: DPL_CURATED_BUCKET, "
            "DPL_CURATED_ENDPOINT, DPL_CURATED_READ_ACCESS_KEY_ID, "
            "DPL_CURATED_READ_SECRET_ACCESS_KEY\n"
        ),
        "stdout": "",
    },
    "partitioned-data list --cache-root <scratch>/empty": {
        "status": 0,
        "stderr": "",
        "stdout": {"datasets": []},
    },
    "partitioned-data no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}] "
            "[--archive-root ARCHIVE_ROOT] [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] "
            "[--r2-endpoint R2_ENDPOINT] [--work-root WORK_ROOT] [--curation-manifest-sha256 "
            "CURATION_MANIFEST_SHA256] [--recipe RECIPE] [--inventory-manifest "
            "INVENTORY_MANIFEST] [--registry-catalog REGISTRY_CATALOG] [--registry-commit "
            "REGISTRY_COMMIT] [--partition TABLE=COLUMN] [--rows-per-shard ROWS_PER_SHARD] "
            "[--max-shard-bytes MAX_SHARD_BYTES] [--scratch-root SCRATCH_ROOT] [--query QUERY] "
            "[--dataset-id DATASET_ID] [--catalog-sha256 CATALOG_SHA256] "
            "[--partition-set-sha256 PARTITION_SET_SHA256] [--partition-value PARTITION_VALUE] "
            "[--apply] {archive,list,search,load} data-platform-lab partitioned-data: error: "
            "argument operation: invalid choice: 'no-such-operation' (choose from archive, "
            "list, search, load)"
        ),
        "stdout": "",
    },
    "raw-data": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab raw-data [-h] (--sha256 SHA256 | --contract CONTRACT) "
            "[--size-bytes SIZE_BYTES] [--workspace WORKSPACE] [--backend {offline,r2}] "
            "[--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "data-platform-lab raw-data: error: one of the arguments --sha256 --contract is "
            "required"
        ),
        "stdout": "",
    },
    "raw-data --contract <scratch>/missing.json --workspace <scratch>": {
        "status": 1,
        "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        "stdout": "",
    },
    "raw-data --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab raw-data [-h] (--sha256 SHA256 | --contract CONTRACT) "
            "[--size-bytes SIZE_BYTES] [--workspace WORKSPACE] [--backend {offline,r2}] "
            "[--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "options: -h, --help show this help message and exit --sha256 SHA256 --contract "
            "CONTRACT --size-bytes SIZE_BYTES --workspace WORKSPACE --backend {offline,r2} "
            "--cache-root CACHE_ROOT --r2-bucket R2_BUCKET --r2-endpoint R2_ENDPOINT"
        ),
    },
    "raw-data --sha256 00000000... --size-bytes 1 --backend r2 --cache-root <scratch>/empty": {
        "status": 1,
        "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        "stdout": "",
    },
    "raw-data --sha256 00000000... --size-bytes 1 --cache-root <scratch>/cache": {
        "status": 1,
        "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        "stdout": "",
    },
    "raw-data --sha256 00000000... --workspace <scratch>/workspace": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab raw-data [-h] (--sha256 SHA256 | --contract CONTRACT) "
            "[--size-bytes SIZE_BYTES] [--workspace WORKSPACE] [--backend {offline,r2}] "
            "[--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "data-platform-lab raw-data: error: --sha256 requires --size-bytes and excludes "
            "--workspace."
        ),
        "stdout": "",
    },
    "raw-data no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab raw-data [-h] (--sha256 SHA256 | --contract CONTRACT) "
            "[--size-bytes SIZE_BYTES] [--workspace WORKSPACE] [--backend {offline,r2}] "
            "[--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "data-platform-lab raw-data: error: one of the arguments --sha256 --contract is "
            "required"
        ),
        "stdout": "",
    },
    "raw-inventory": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab raw-inventory [-h] --manifest MANIFEST --catalog CATALOG "
            "--commit COMMIT [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "[--verify-bytes] data-platform-lab raw-inventory: error: the following arguments "
            "are required: --manifest, --catalog, --commit"
        ),
        "stdout": "",
    },
    "raw-inventory --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab raw-inventory [-h] --manifest MANIFEST --catalog CATALOG "
            "--commit COMMIT [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "[--verify-bytes] options: -h, --help show this help message and exit --manifest "
            "MANIFEST --catalog CATALOG --commit COMMIT --r2-bucket R2_BUCKET --r2-endpoint "
            "R2_ENDPOINT --verify-bytes"
        ),
    },
    (
        "raw-inventory --manifest <scratch>/batch/inventory.json --catalog "
        "<scratch>/batch/catalog.json --commit aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    ): {
        "status": 3,
        "stderr": (
            "Object storage role raw-mirror-read is not usable.; missing: DPL_MIRROR_BUCKET, "
            "DPL_MIRROR_ENDPOINT, DPL_MIRROR_ACCESS_KEY_ID, DPL_MIRROR_SECRET_ACCESS_KEY\n"
        ),
        "stdout": "",
    },
    (
        "raw-inventory --manifest <scratch>/missing.json --catalog <scratch>/batch/catalog.json "
        "--commit aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    ): {
        "status": 1,
        "stderr": "Inventory audit failed; check pinned inputs and private mirror access.\n",
        "stdout": "",
    },
    "raw-inventory no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab raw-inventory [-h] --manifest MANIFEST --catalog CATALOG "
            "--commit COMMIT [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT] "
            "[--verify-bytes] data-platform-lab raw-inventory: error: the following arguments "
            "are required: --manifest, --catalog, --commit"
        ),
        "stdout": "",
    },
    (
        "research-data archive-generic --work-root <scratch>/batch/silver "
        "--curation-manifest-sha256 42da8b42... --recipe <scratch>/batch/recipe.json "
        "--inventory-manifest <scratch>/batch/inventory.json --registry-catalog "
        "<scratch>/batch/catalog.json --registry-commit "
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --backend local --archive-root "
        "<scratch>/archive --apply"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "catalog_sha256": "11bdf5f1a0b0f1b16c20e81b6437c8dba047c2946dc7e9de29ba958e4b31cb9e",
            "catalogue_published": True,
            "files_published": 1,
            "files_reused": 0,
            "tables": [
                {
                    "catalog_sha256": (
                        "11bdf5f1a0b0f1b16c20e81b6437c8dba047c2946dc7e9de29ba958e4b31cb9e"
                    ),
                    "columns": [
                        {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                        {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                    ],
                    "curation_manifest_sha256": (
                        "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1"
                    ),
                    "dataset_id": "example.observations",
                    "description": "Example annual observations",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": ["year"],
                    "inventory_sha256": (
                        "ab16b6b15afc2c2dcbe329f6013a7a4f26e2e5e229ff63dae9677a1eafc26152"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "78c3731799efa5adba8650fa89cb9e8b05eccda6760c4ed160bf68d0328b9c8d"
                    ),
                    "registry_catalog_sha256": (
                        "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                    ),
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 2,
                    "size_bytes": 355,
                    "source_inputs": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example",
                            "description": "Reviewed source values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/aaaaaaaaaaaaaaaaaaaa"
                                "aaaaaaaaaaaaaaaaaaaa/datasets/example/metadata.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/0",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801"
                                        "e646ac043"
                                    ),
                                    "size_bytes": 26,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2021",
                                "url": "https://example.org/source",
                            },
                            "title": "Example annual observations",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1"
                    ),
                    "year_column": None,
                },
            ],
            "vintage_sha256": "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1",
        },
    },
    (
        "research-data list --backend local --archive-root <scratch>/archive --cache-root "
        "<scratch>/listed"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "datasets": [
                {
                    "catalog_sha256": (
                        "11bdf5f1a0b0f1b16c20e81b6437c8dba047c2946dc7e9de29ba958e4b31cb9e"
                    ),
                    "columns": [
                        {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                        {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                    ],
                    "curation_manifest_sha256": (
                        "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1"
                    ),
                    "dataset_id": "example.observations",
                    "description": "Example annual observations",
                    "engine_version": "v2.0.1",
                    "first_year": None,
                    "geographies": [],
                    "geography_column": None,
                    "grain": ["year"],
                    "inventory_sha256": (
                        "ab16b6b15afc2c2dcbe329f6013a7a4f26e2e5e229ff63dae9677a1eafc26152"
                    ),
                    "last_year": None,
                    "layer": "silver",
                    "model_sql_sha256": None,
                    "model_version": 1,
                    "parquet_sha256": (
                        "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95"
                    ),
                    "postgres_relation": None,
                    "recipe_sha256": (
                        "78c3731799efa5adba8650fa89cb9e8b05eccda6760c4ed160bf68d0328b9c8d"
                    ),
                    "registry_catalog_sha256": (
                        "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                    ),
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "registry_repository": "DiogoRibeiro7/data",
                    "rows": 2,
                    "size_bytes": 355,
                    "source_inputs": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        },
                    ],
                    "sources": [
                        {
                            "dataset_id": "example",
                            "description": "Reviewed source values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/aaaaaaaaaaaaaaaaaaaa"
                                "aaaaaaaaaaaaaaaaaaaa/datasets/example/metadata.yaml"
                            ),
                            "objects": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/0",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801"
                                        "e646ac043"
                                    ),
                                    "size_bytes": 26,
                                },
                            ],
                            "redistribution": "allowed",
                            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2021",
                                "url": "https://example.org/source",
                            },
                            "title": "Example annual observations",
                        },
                    ],
                    "state": "archived_parquet",
                    "vintage_sha256": (
                        "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1"
                    ),
                    "year_column": None,
                },
            ],
        },
    },
    (
        "research-data load --backend local --archive-root <scratch>/archive --cache-root "
        "<scratch>/cache --dataset-id example.observations --catalog-sha256 11bdf5f1... "
        "--parquet-sha256 837de8b1..."
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "catalog_sha256": "11bdf5f1a0b0f1b16c20e81b6437c8dba047c2946dc7e9de29ba958e4b31cb9e",
            "columns": [
                {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
            ],
            "curation_manifest_sha256": (
                "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1"
            ),
            "dataset_id": "example.observations",
            "description": "Example annual observations",
            "engine_version": "v2.0.1",
            "first_year": None,
            "geographies": [],
            "geography_column": None,
            "grain": ["year"],
            "inventory_sha256": "ab16b6b15afc2c2dcbe329f6013a7a4f26e2e5e229ff63dae9677a1eafc26152",
            "last_year": None,
            "layer": "silver",
            "model_sql_sha256": None,
            "model_version": 1,
            "parquet_sha256": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95",
            "path": (
                "<scratch>/cache/parquet/v1/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9"
                "389cd6974a95.parquet"
            ),
            "postgres_relation": None,
            "recipe_sha256": "78c3731799efa5adba8650fa89cb9e8b05eccda6760c4ed160bf68d0328b9c8d",
            "registry_catalog_sha256": (
                "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
            ),
            "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "registry_repository": "DiogoRibeiro7/data",
            "rows": 2,
            "selected_columns": ["year", "value"],
            "size_bytes": 355,
            "source_inputs": [
                {
                    "dataset_id": "example",
                    "path": "datasets/example/raw/0",
                    "sha256": "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043",
                    "size_bytes": 26,
                },
            ],
            "sources": [
                {
                    "dataset_id": "example",
                    "description": "Reviewed source values",
                    "license_name": "CC BY 4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "metadata_url": (
                        "https://github.com/DiogoRibeiro7/data/blob/aaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        "aaaaaaaaaaaa/datasets/example/metadata.yaml"
                    ),
                    "objects": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        },
                    ],
                    "redistribution": "allowed",
                    "registry_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "source": {
                        "publisher": "Example publisher",
                        "snapshot": "2021",
                        "url": "https://example.org/source",
                    },
                    "title": "Example annual observations",
                },
            ],
            "state": "archived_parquet",
            "vintage_sha256": "42da8b4217982264c0dd462c1fa0bd9c72ea7ac77e9197c36fc63d9f57d141e1",
            "year_column": None,
        },
    },
    "tidb": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab tidb [-h] "
            "{check,connect,identities,capabilities,publish,verify,tiflash,quota} ... "
            "data-platform-lab tidb: error: the following arguments are required: command"
        ),
        "stdout": "",
    },
    "tidb --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb [-h] "
            "{check,connect,identities,capabilities,publish,verify,tiflash,quota} ... "
            "positional arguments: "
            "{check,connect,identities,capabilities,publish,verify,tiflash,quota} check "
            "Validate settings for one role; no connection. connect Connect over TLS and report "
            "value-free facts. identities Create the database, writer and reader. capabilities "
            "Documented versus verified capabilities. publish Preview or publish one pinned "
            "Parquet table. verify Re-verify an accepted table as the reader. tiflash TiFlash "
            "pilot on an accepted table. quota Measure what SQL exposes and assess it. options: "
            "-h, --help show this help message and exit"
        ),
    },
    "tidb capabilities --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb capabilities [-h] [--writer] [--tiflash] "
            "[--wait-seconds WAIT_SECONDS] [--output OUTPUT] options: -h, --help show this help "
            "message and exit --writer Also run probes that write. --tiflash Also probe TiFlash "
            "and indexes. --wait-seconds WAIT_SECONDS --output OUTPUT"
        ),
    },
    "tidb check --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb check [-h] --role {admin,writer,reader} options: -h, "
            "--help show this help message and exit --role {admin,writer,reader}"
        ),
    },
    "tidb check --role reader": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "status": "failed",
        },
    },
    "tidb check --role writer": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the writer role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_WRITER_USER", "TIDB_WRITER_PASSWORD"],
            "status": "failed",
        },
    },
    "tidb connect --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb connect [-h] --role {admin,writer,reader} options: "
            "-h, --help show this help message and exit --role {admin,writer,reader}"
        ),
    },
    "tidb identities": {
        "status": 4,
        "stderr": "",
        "stdout": {
            "error": "Identities are provisioned locally, from the repository root.",
            "status": "failed",
        },
    },
    "tidb identities --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb identities [-h] [--apply] [--rotate {writer,reader}] "
            "options: -h, --help show this help message and exit --apply --rotate "
            "{writer,reader}"
        ),
    },
    "tidb no-such-operation": {
        "status": 2,
        "stderr": (
            "usage: data-platform-lab tidb [-h] "
            "{check,connect,identities,capabilities,publish,verify,tiflash,quota} ... "
            "data-platform-lab tidb: error: argument command: invalid choice: "
            "'no-such-operation' (choose from check, connect, identities, capabilities, "
            "publish, verify, tiflash, quota)"
        ),
        "stdout": "",
    },
    "tidb publish --dataset example.observations --catalog 00000000... --parquet 837de8b1...": {
        "status": 4,
        "stderr": "",
        "stdout": {"error": "Pinned catalogue is not in the offline cache.", "status": "failed"},
    },
    "tidb publish --dataset example.observations --catalog 11bdf5f1... --parquet 837de8b1...": {
        "status": 4,
        "stderr": "",
        "stdout": {"error": "recorded", "status": "failed"},
    },
    (
        "tidb publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 0,
        "stderr": "",
        "stdout": {
            "plan": {
                "catalog_sha256": (
                    "11bdf5f1a0b0f1b16c20e81b6437c8dba047c2946dc7e9de29ba958e4b31cb9e"
                ),
                "content_sha256": (
                    "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                ),
                "dataset_id": "example.observations",
                "ddl": (
                    "CREATE TABLE `observations__837de8b1d4da` (\n  `year` INT NOT NULL,\n  "
                    "`value` DOUBLE,\n  PRIMARY KEY (`year`)\n)"
                ),
                "keys": ["year"],
                "parquet_sha256": (
                    "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95"
                ),
                "rows": 2,
                "table": "observations__837de8b1d4da",
            },
            "status": "preview",
        },
    },
    (
        "tidb publish --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/empty"
    ): {
        "status": 4,
        "stderr": "",
        "stdout": {"error": "Pinned catalogue is not in the offline cache.", "status": "failed"},
    },
    "tidb publish --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb publish [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--apply] "
            "[--essential] [--batch-size BATCH_SIZE] [--receipt RECEIPT] options: -h, --help "
            "show this help message and exit --dataset DATASET e.g. "
            "gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 (exact pin). "
            "--parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} --cache-root "
            "CACHE_ROOT --apply --essential --batch-size BATCH_SIZE --receipt RECEIPT"
        ),
    },
    "tidb quota --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb quota [-h] [--role {reader,writer}] [--output "
            "OUTPUT] options: -h, --help show this help message and exit --role {reader,writer} "
            "--output OUTPUT"
        ),
    },
    (
        "tidb tiflash --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "status": "failed",
        },
    },
    "tidb tiflash --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb tiflash [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--apply] "
            "[--wait-seconds WAIT_SECONDS] [--output OUTPUT] options: -h, --help show this help "
            "message and exit --dataset DATASET e.g. gdp-resilience.wdi_observations --catalog "
            "CATALOG Catalogue SHA-256 (exact pin). --parquet PARQUET Parquet SHA-256 (exact "
            "pin). --backend {r2,cache} --cache-root CACHE_ROOT --apply Request the replica "
            "(writer). --wait-seconds WAIT_SECONDS --output OUTPUT"
        ),
    },
    (
        "tidb verify --dataset example.observations --catalog 11bdf5f1... --parquet 837de8b1... "
        "--cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "status": "failed",
        },
    },
    "tidb verify --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab tidb verify [-h] --dataset DATASET --catalog CATALOG "
            "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT] [--output "
            "OUTPUT] options: -h, --help show this help message and exit --dataset DATASET e.g. "
            "gdp-resilience.wdi_observations --catalog CATALOG Catalogue SHA-256 (exact pin). "
            "--parquet PARQUET Parquet SHA-256 (exact pin). --backend {r2,cache} --cache-root "
            "CACHE_ROOT --output OUTPUT"
        ),
    },
}
"""Every outcome of ``scenarios`` on the lab at SOURCE_COMMIT, by name."""
REGISTERED: dict[str, Any] = {
    "config quota --help": {
        "status": 0,
        "stderr": "",
        "stdout": (
            "usage: data-platform-lab config quota [-h] [--measurements MEASUREMENTS] "
            "[--provider {}] options: -h, --help show this help message and exit --measurements "
            "MEASUREMENTS --provider {}"
        ),
    },
    "default cache root": [".cache/data-platform-connectors/sources"],
    "raw-data --contract <scratch>/missing.json --workspace <scratch>": {
        "status": 1,
        "stderr": "No raw contract resolver is registered; a composition root, such as the lab, "
        "must register one.\n",
        "stdout": "",
    },
    "tidb check --role reader": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_DATABASE", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "status": "failed",
        },
    },
    "tidb check --role writer": {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the writer role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_DATABASE", "TIDB_WRITER_USER", "TIDB_WRITER_PASSWORD"],
            "status": "failed",
        },
    },
    (
        "tidb tiflash --dataset example.observations --catalog 11bdf5f1... --parquet "
        "837de8b1... --cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_DATABASE", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "status": "failed",
        },
    },
    (
        "tidb verify --dataset example.observations --catalog 11bdf5f1... --parquet 837de8b1... "
        "--cache-root <scratch>/cache"
    ): {
        "status": 2,
        "stderr": "",
        "stdout": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "invalid": [],
            "missing": ["TIDB_HOST", "TIDB_DATABASE", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "status": "failed",
        },
    },
}
"""The outcomes that the lab's registrations decide, as they are here, where none is made."""

LAB_PROVIDERS = (
    "cloudflare-r2",
    "neon",
    "tidb-starter",
    "mongodb-atlas",
    "motherduck",
    "mongodb",
    "bigquery",
    "firestore",
    "gcs",
    "biglake",
    "pubsub",
)
"""The IDs of the providers that the lab's package root registers at SOURCE_COMMIT, in its order."""
LAB_CACHE = ".cache/data-platform-lab/research"
"""The lab's default ``--cache-root`` of the provider commands, under the home directory."""
CONNECTORS_CACHE = ".cache/data-platform-connectors/sources"
"""Connectors' own default ``--cache-root``, which nothing here changes."""


# Tests.


def _batch(root: Path) -> list[str]:
    root.mkdir(parents=True)
    return generic_archive._batch(root)


def _modules() -> SimpleNamespace:
    return SimpleNamespace(dispatch=dispatcher.main, support=support, batch=_batch)


def _provider(provider_id: str) -> Provider:
    """A synthetic provider: the lab's ID, and nothing else of the lab's."""
    return Provider(
        provider_id=provider_id,
        supplier="Example supplier",
        service="Example service",
        plan="Example plan",
        env_file=None,
        capabilities={},
        quotas=(),
        spending_guard="none",
        docs="https://example.org/providers",
    )


def _contracts(
    resolver: RawResolver, contracts: tuple[Path, ...], workspace: Path
) -> dict[str, object]:
    """A synthetic contract resolver, which cannot read the contract files it is given."""
    raise ValueError("The example contracts cannot be read.")


@contextlib.contextmanager
def lakehouse_services_removed() -> Iterator[None]:
    """No resolver or Parquet exporter installed in connectors; the previous ones again after."""
    resolver = support.install_source_resolver(None)
    exporter = motherduck.install_parquet_exporter(None)
    try:
        yield
    finally:
        support.install_source_resolver(resolver)
        motherduck.install_parquet_exporter(exporter)


@pytest.fixture
def unregistered(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Registries as a process starts them: no provider, contract resolver or lakehouse service.

    Connectors' registry and the lakehouse's contract resolvers cannot be emptied, so the test
    gets empty ones of its own. Nothing here sets connectors' defaults, which hold their own
    values.
    """
    monkeypatch.setattr(providers, "_registered", {})
    monkeypatch.setattr(raw_extensions, "_resolvers", [])
    assert tidb_settings.DEFAULT_DATABASE is None
    assert Path.home() / CONNECTORS_CACHE == support.DEFAULT_CACHE
    with lakehouse_services_removed():
        yield


def register_like_the_lab(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register what the lab's package root registers, with neutral values where none is shown."""
    providers.install_providers({name: _provider(name) for name in LAB_PROVIDERS})
    monkeypatch.setattr(tidb_settings, "DEFAULT_DATABASE", "example_database")
    monkeypatch.setattr(support, "DEFAULT_CACHE", Path.home() / LAB_CACHE)
    raw_extensions.register_contract_resolver(_contracts)


def test_every_outcome_is_the_lab_s_but_those_the_lab_s_registrations_decide(
    tmp_path: Path, unregistered: None
) -> None:
    results = scenarios(_modules(), tmp_path)
    assert results.keys() == EXPECTED.keys()
    shared = [name for name in EXPECTED if name not in REGISTERED]
    assert {name: results[name] for name in shared} == {name: EXPECTED[name] for name in shared}
    assert {name: results[name] for name in REGISTERED} == REGISTERED


def test_registering_what_the_lab_registers_restores_every_outcome(
    tmp_path: Path, unregistered: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_like_the_lab(monkeypatch)
    assert scenarios(_modules(), tmp_path) == EXPECTED


def test_the_outcomes_that_differ_differ_only_by_the_lab_s_registrations() -> None:
    assert set(REGISTERED) == {
        "config quota --help",
        "default cache root",
        "raw-data --contract <scratch>/missing.json --workspace <scratch>",
        "tidb check --role reader",
        "tidb check --role writer",
        "tidb tiflash --dataset example.observations --catalog 11bdf5f1... --parquet 837de8b1... "
        "--cache-root <scratch>/cache",
        "tidb verify --dataset example.observations --catalog 11bdf5f1... --parquet 837de8b1... "
        "--cache-root <scratch>/cache",
    }
    choices = "{" + ",".join(sorted(LAB_PROVIDERS)) + "}"
    help_text = EXPECTED["config quota --help"]["stdout"]
    assert help_text.count(choices) == 2
    assert REGISTERED["config quota --help"]["stdout"] == help_text.replace(choices, "{}")
    assert EXPECTED["default cache root"] == [LAB_CACHE]
    assert REGISTERED["default cache root"] == [CONNECTORS_CACHE]
    contract = "raw-data --contract <scratch>/missing.json --workspace <scratch>"
    lab, here = EXPECTED[contract], REGISTERED[contract]
    assert lab["status"] == here["status"] == 1
    assert lab["stdout"] == here["stdout"] == ""
    assert (
        lab["stderr"] == "Raw resolution failed; check the trusted pin, cache and mirror access.\n"
    )
    assert here["stderr"] == composed.NO_CONTRACT_RESOLVER_LINE
    for name in REGISTERED:
        if name.startswith("tidb "):
            lab, here = EXPECTED[name]["stdout"], REGISTERED[name]["stdout"]
            assert "TIDB_DATABASE" not in lab["missing"]
            assert here["missing"] == [
                *lab["missing"][:1],
                "TIDB_DATABASE",
                *lab["missing"][1:],
            ]
            assert {**here, "missing": lab["missing"]} == lab
