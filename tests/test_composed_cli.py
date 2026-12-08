"""The composed commands (P6-10): connectors' and the lakehouse's commands under the lab's names.

The dispatcher imports none of them until one runs; a provider command installs the lakehouse's
pinned-source resolver and Parquet export into connectors, unless the caller installed its own
first; ``config`` and the lakehouse commands install nothing; and nothing here registers a
provider or sets a deployment's default. With the same registrations, every composed command
behaves exactly as connectors' or the lakehouse's own command does.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import subprocess
import sys
import textwrap
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from data_platform_connectors.cli import config as connectors_config
from data_platform_connectors.cli import google, mongodb, motherduck, support, tidb
from data_platform_connectors.providers import registry as providers
from data_platform_core.config.extensions import RegistryError
from data_platform_core.config.providers import Provider
from data_platform_core.tables import PublicationError
from data_platform_lakehouse.archive import partitioned_cli
from data_platform_lakehouse.archive.source import resolve_pinned_source
from data_platform_lakehouse.curation import cli as curation_cli
from data_platform_lakehouse.parquet.export import export_parquet
from data_platform_lakehouse.raw import cli as raw_cli
from data_platform_lakehouse.raw import extensions as raw_extensions
from data_platform_lakehouse.raw import inventory_cli
from support import generic_archive

from data_platform_pipelines.cli import composed
from data_platform_pipelines.cli import main as dispatcher

SOURCE = Path(__file__).resolve().parents[1] / "src" / "data_platform_pipelines"
Command = Callable[..., None]
OWN: dict[str, Command] = {
    "config": connectors_config.main,
    "gcp": google.gcp_main,
    "bigquery": google.bigquery_main,
    "firestore": google.firestore_main,
    "mongodb": mongodb.main,
    "motherduck": motherduck.main,
    "tidb": tidb.main,
    "generic-curate": curation_cli.main,
    "raw-data": raw_cli.main,
    "raw-inventory": inventory_cli.main,
    "partitioned-data": partitioned_cli.main,
}
"""Each composed command's own command: connectors' or the lakehouse's ``main``."""
PROVIDER_COMMANDS = ("gcp", "bigquery", "firestore", "mongodb", "motherduck", "tidb")
"""The commands that read pinned tables, and so install the lakehouse's services."""
OPERATIONS: dict[str, tuple[str, ...]] = {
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
}
"""The operations of connectors' commands."""
REFUSALS = (
    ("config", "check", "--role", "curated-read", "--no-legacy"),
    ("config", "check", "--names", "EXAMPLE_SETTING"),
    ("config", "files"),
    ("config", "roles"),
    ("config", "providers"),
    ("config", "quota"),
    ("gcp", "check"),
    ("gcp", "quota"),
    ("bigquery", "inspect"),
    ("firestore", "inspect"),
    ("mongodb", "check"),
    ("mongodb", "tier"),
    ("mongodb", "quota"),
    ("mongodb", "access", "grant", "--ip", "8.8.8.8"),
    ("motherduck", "check"),
    ("motherduck", "quota"),
    ("motherduck", "query", "--sql", "SELECT 1", "--policy", "remote"),
    ("tidb", "check", "--role", "reader"),
    ("tidb", "identities"),
    ("tidb", "quota"),
    ("partitioned-data", "list", "--backend", "r2"),
)
"""Command lines refused before any connection: missing settings, or a request refused offline."""
LAB_ONLY = (
    "benchmark",
    "broker",
    "iceberg",
    "metadata",
    "recovery",
    "storage",
    "stream",
    "warehouse",
)
"""The lab's commands that neither connectors nor the lakehouse provides: they stay in the lab."""
DRIVERS = (
    "duckdb",
    "pyarrow",
    "pymysql",
    "pymongo",
    "psycopg",
    "boto3",
    "botocore",
    "google",
    "grpc",
    "fastapi",
    "uvicorn",
)
"""Drivers and SDKs of connectors' and the lakehouse's commands, and of this package's."""
DATASET = "example.observations"
PINS = ("--dataset", DATASET, "--catalog", "0" * 64, "--parquet", "1" * 64)
"""Pins of a table that is in no cache."""
NO_RESOLVER = "RuntimeError: No source resolver is installed; the data-platform-lab entry point "
NO_RESOLVER += "installs one."
NO_EXPORTER = "RuntimeError: No Parquet exporter is installed; the data-platform-lab entry point "
NO_EXPORTER += "installs one."


def _installed() -> tuple[object, object]:
    """The resolver and exporter installed in connectors, without changing them."""
    resolver = support.install_source_resolver(None)
    support.install_source_resolver(resolver)
    exporter = motherduck.install_parquet_exporter(None)
    motherduck.install_parquet_exporter(exporter)
    return resolver, exporter


@pytest.fixture
def no_services() -> Iterator[None]:
    """No resolver or exporter installed, as in a new process; the previous ones again after."""
    resolver = support.install_source_resolver(None)
    exporter = motherduck.install_parquet_exporter(None)
    try:
        yield
    finally:
        support.install_source_resolver(resolver)
        motherduck.install_parquet_exporter(exporter)


@pytest.fixture
def no_providers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connectors' provider registry as a process starts it: empty."""
    monkeypatch.setattr(providers, "_registered", {})


@contextlib.contextmanager
def _command_line(directory: Path) -> Iterator[None]:
    """Run in ``directory`` with no setting in the environment and a home directory there."""
    saved = dict(os.environ)
    here = Path.cwd()
    keep = {"PATH", "PATHEXT", "SYSTEMDRIVE", "SYSTEMROOT", "TEMP", "TMP", "TMPDIR", "WINDIR"}
    for name in [name for name in os.environ if name.upper() not in keep]:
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


def _outcome(command: Callable[[list[str]], None], argv: list[str], scratch: Path) -> Any:
    """Exit status (or exception), standard output and standard error of ``command(argv)``."""
    out, err = io.StringIO(), io.StringIO()
    status: object = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), _command_line(scratch):
        try:
            command(argv)
        except SystemExit as stop:
            status = stop.code
        except Exception as error:
            status = f"{type(error).__name__}: {error}"
    return status, out.getvalue(), err.getvalue()


def _composed(name: str) -> Callable[[list[str]], None]:
    return lambda argv: dispatcher.main([name, *argv])


def _own(name: str) -> Callable[[list[str]], None]:
    return lambda argv: OWN[name](argv)


def _provider(provider_id: str) -> Provider:
    """A synthetic provider."""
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


def _python(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script)],
        capture_output=True,
        text=True,
        check=False,
    )


def test_the_dispatcher_runs_every_composed_command_under_the_lab_s_name() -> None:
    for name in OWN:
        module, function = dispatcher._COMMANDS[name]
        assert module == composed.__name__, name
        assert function == f"{name.replace('-', '_')}_main", name


def test_importing_the_dispatcher_imports_no_command_service_or_driver() -> None:
    """Nothing heavy is imported until a command runs, and the wiring itself imports no driver."""
    result = _python(
        f"""
        import sys

        def loaded(*names):
            return sorted(
                module
                for module in sys.modules
                if any(module == name or module.startswith(name + ".") for name in names)
            )

        import data_platform_pipelines.cli.main
        heavy = ("data_platform_connectors", "data_platform_lakehouse", "{composed.__name__}")
        assert not loaded(*heavy, *{DRIVERS!r}), loaded(*heavy, *{DRIVERS!r})
        from data_platform_pipelines.cli import composed
        composed.install_lakehouse_services()
        assert not loaded(*{DRIVERS!r}), loaded(*{DRIVERS!r})
        """
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("name", [name for name in OWN if name not in PROVIDER_COMMANDS])
def test_config_and_the_lakehouse_commands_install_no_service(
    name: str, no_services: None, tmp_path: Path
) -> None:
    assert _outcome(_composed(name), ["--help"], tmp_path)[0] == 0
    assert _installed() == (None, None)


@pytest.mark.parametrize("name", PROVIDER_COMMANDS)
def test_a_provider_command_installs_the_lakehouse_s_resolver_and_exporter(
    name: str, no_services: None, tmp_path: Path
) -> None:
    assert _outcome(_composed(name), ["--help"], tmp_path)[0] == 0
    assert _installed() == (resolve_pinned_source, export_parquet)


def test_installing_again_changes_nothing(no_services: None) -> None:
    composed.install_lakehouse_services()
    composed.install_lakehouse_services()
    assert _installed() == (resolve_pinned_source, export_parquet)


def test_the_services_a_caller_installed_first_are_the_ones_a_command_uses(
    no_services: None, tmp_path: Path
) -> None:
    calls: list[str] = []

    def resolver(dataset_id: str, *args: object, **kwargs: object) -> Any:
        calls.append(dataset_id)
        raise PublicationError("The caller's resolver ran.")

    def exporter(engine: object, sql: str, parameters: Sequence[object], path: Path) -> Any:
        raise AssertionError("not called")

    support.install_source_resolver(resolver)
    motherduck.install_parquet_exporter(exporter)
    status, out, err = _outcome(_composed("tidb"), ["publish", *PINS], tmp_path)
    assert (status, json.loads(out), err) == (
        4,
        {"error": "The caller's resolver ran.", "status": "failed"},
        "",
    )
    assert calls == [DATASET]
    composed.install_lakehouse_services()
    assert _installed() == (resolver, exporter)


@pytest.mark.parametrize(
    "argv",
    [
        ["tidb", "publish", *PINS],
        ["tidb", "verify", *PINS],
        ["mongodb", "publish", *PINS],
        ["motherduck", "publish", *PINS],
        ["motherduck", "query", "--sql", "SELECT 1", *PINS],
        ["bigquery", "publish", *PINS],
        ["firestore", "publish", *PINS],
    ],
    ids=" ".join,
)
def test_without_the_wiring_a_pinned_command_fails_as_connectors_own_command_does(
    argv: list[str], no_services: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(composed, "install_lakehouse_services", lambda: None)
    name, *rest = argv
    rest += ["--cache-root", str(tmp_path / "empty")]
    own = _outcome(_own(name), rest, tmp_path)
    assert _outcome(_composed(name), rest, tmp_path) == own
    if name == "tidb":
        assert own == (NO_RESOLVER, "", "")


def test_with_the_wiring_a_pinned_command_reads_the_lakehouse_s_offline_cache(
    no_services: None, tmp_path: Path
) -> None:
    argv = ["publish", *PINS, "--cache-root", str(tmp_path / "empty")]
    status, out, err = _outcome(_composed("tidb"), argv, tmp_path)
    assert (status, json.loads(out), err) == (
        4,
        {"error": "Pinned catalogue is not in the offline cache.", "status": "failed"},
        "",
    )


def test_query_parquet_out_writes_through_the_lakehouse_s_export_and_only_with_the_wiring(
    no_services: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    (tmp_path / "batch").mkdir()
    inputs = generic_archive._batch(tmp_path / "batch")
    local = ["--backend", "local", "--archive-root", str(tmp_path / "archive")]
    research = ["research-data", "archive-generic", *inputs, *local, "--apply"]
    assert _outcome(dispatcher.main, research, tmp_path)[0] == 0
    listing = ["research-data", "list", *local, "--cache-root", str(tmp_path / "listed")]
    status, out, _ = _outcome(dispatcher.main, listing, tmp_path)
    (entry,) = json.loads(out)["datasets"]
    catalog, parquet = entry["catalog_sha256"], entry["parquet_sha256"]
    cache = str(tmp_path / "cache")
    load = ["research-data", "load", *local, "--cache-root", cache, "--dataset-id", DATASET]
    load += ["--catalog-sha256", catalog, "--parquet-sha256", parquet]
    assert _outcome(dispatcher.main, load, tmp_path)[0] == 0
    pins = ["--dataset", DATASET, "--catalog", catalog, "--parquet", parquet]
    query = ["query", "--sql", "SELECT year, value FROM source", *pins, "--cache-root", cache]

    # A caller that installs the resolver but no exporter: as connectors' own command.
    support.install_source_resolver(resolve_pinned_source)
    monkeypatch.setattr(composed, "install_lakehouse_services", lambda: None)
    target = ["--parquet-out", str(tmp_path / "unwired.parquet")]
    own = _outcome(_own("motherduck"), [*query, *target], tmp_path)
    assert _outcome(_composed("motherduck"), [*query, *target], tmp_path) == own
    assert own[0] == NO_EXPORTER
    monkeypatch.undo()

    status, out, err = _outcome(
        _composed("motherduck"),
        [*query, "--parquet-out", str(tmp_path / "result.parquet")],
        tmp_path,
    )
    assert (status, err) == (0, "")
    assert json.loads(out)["parquet"]["verified"] is True


def test_raw_data_contract_without_a_resolver_exits_1_with_one_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The lakehouse's own command raises; the composed one says what is missing and exits 1."""
    monkeypatch.setattr(raw_extensions, "_resolvers", [])
    argv = ["--contract", str(tmp_path / "missing.json"), "--workspace", str(tmp_path)]
    assert _outcome(_own("raw-data"), argv, tmp_path) == (
        f"RegistryError: {composed.NO_CONTRACT_RESOLVER}",
        "",
        "",
    )
    assert _outcome(_composed("raw-data"), argv, tmp_path) == (
        1,
        "",
        "No raw contract resolver is registered; a composition root, such as the lab, must "
        "register one.\n",
    )


def test_raw_data_contract_with_a_resolver_is_the_lakehouse_s_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def contracts(resolver: object, files: tuple[Path, ...], workspace: Path) -> dict[str, object]:
        return {"contracts": [path.name for path in files], "workspace": workspace.name}

    monkeypatch.setattr(raw_extensions, "_resolvers", [])
    raw_extensions.register_contract_resolver(contracts)
    argv = ["--contract", str(tmp_path / "example.json"), "--workspace", str(tmp_path)]
    own = _outcome(_own("raw-data"), argv, tmp_path)
    assert _outcome(_composed("raw-data"), argv, tmp_path) == own
    assert own[0] == 0 and json.loads(own[1]) == {
        "contracts": ["example.json"],
        "workspace": tmp_path.name,
    }


@pytest.mark.parametrize(
    "error",
    [
        RegistryError("A raw contract resolver is already registered."),
        ValueError(composed.NO_CONTRACT_RESOLVER),
        RuntimeError("example"),
    ],
    ids=repr,
)
def test_raw_data_lets_every_other_error_through(
    error: Exception, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
        raise error

    monkeypatch.setattr(raw_cli, "main", fail)
    with pytest.raises(type(error)) as raised:
        composed.raw_data_main(["--contract", "example.json", "--workspace", "."])
    assert raised.value is error


@pytest.mark.parametrize("name", [*LAB_ONLY, "no-such-command"])
def test_an_unknown_command_exits_2_and_lists_the_commands(
    name: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as stopped:
        dispatcher.main([name, "--help"])
    assert stopped.value.code == 2
    error = " ".join(capsys.readouterr().err.split())
    assert f"error: unknown command {name!r}." in error
    assert f"Commands: {', '.join(sorted(dispatcher._COMMANDS))}." in error
    assert set(OWN) <= set(dispatcher._COMMANDS)


def test_this_package_registers_no_provider_and_sets_no_deployment_default() -> None:
    """In a new process, after importing every module here and installing the services."""
    result = _python(
        """
        import importlib, pkgutil
        from pathlib import Path

        import data_platform_pipelines
        from data_platform_connectors.analytical.motherduck import capabilities as motherduck
        from data_platform_connectors.cli import support
        from data_platform_connectors.document.mongodb import capabilities as mongodb
        from data_platform_connectors.providers import registry
        from data_platform_connectors.relational.tidb import settings as tidb
        from data_platform_lakehouse.raw import extensions

        package = data_platform_pipelines
        for info in pkgutil.walk_packages(package.__path__, f"{package.__name__}."):
            importlib.import_module(info.name)
        from data_platform_pipelines.cli import composed

        composed.install_lakehouse_services()
        assert not registry.REGISTRATIONS._pending
        assert dict(registry.PROVIDERS) == {}
        assert tidb.DEFAULT_DATABASE is None
        assert support.DEFAULT_CACHE == Path.home() / ".cache/data-platform-connectors/sources"
        assert (mongodb.VECTOR_SEED, motherduck.VECTOR_SEED) == ("dpl-probe", "dpl-probe")
        assert not extensions.CONTRACT_RESOLVERS._pending and not extensions._resolvers
        """
    )
    assert result.returncode == 0, result.stderr


def test_no_module_here_registers_a_provider_or_sets_a_deployment_default() -> None:
    """The lab's package root does both; no module here may, whether it is imported or not."""
    registering = {"install_providers", "register_contract_resolver", "add_loader"}
    defaults = {"DEFAULT_DATABASE", "DEFAULT_CACHE", "VECTOR_SEED"}
    found: list[str] = []
    for path in sorted(SOURCE.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            where = f"{path.relative_to(SOURCE)}:{getattr(node, 'lineno', 0)}"
            if isinstance(node, ast.Call):
                function = node.func
                name = function.attr if isinstance(function, ast.Attribute) else ""
                name = function.id if isinstance(function, ast.Name) else name
                if name in registering:
                    found.append(f"{where} calls {name}")
                arguments = [arg.value for arg in node.args if isinstance(arg, ast.Constant)]
                if name == "setattr" and defaults & set(map(str, arguments)):
                    found.append(f"{where} sets a default")
            targets: list[ast.expr] = []
            if isinstance(node, ast.Assign):
                targets = node.targets
            elif isinstance(node, ast.AugAssign | ast.AnnAssign):
                targets = [node.target]
            for target in targets:
                if isinstance(target, ast.Attribute) and target.attr in defaults:
                    found.append(f"{where} assigns {target.attr}")
    assert found == []


@pytest.mark.parametrize("registered", ["no providers", "synthetic providers"])
@pytest.mark.parametrize("name", list(OWN))
def test_a_composed_command_behaves_as_its_own_command(
    name: str, registered: str, no_providers: None, no_services: None, tmp_path: Path
) -> None:
    if registered == "synthetic providers":
        providers.install_providers(
            {item: _provider(item) for item in ("example-provider", "example-store")}
        )
    lines = [["--help"], [], ["no-such-operation"]]
    lines += [[operation, "--help"] for operation in OPERATIONS.get(name, ())]
    lines += [list(argv[1:]) for argv in REFUSALS if argv[0] == name]
    for argv in lines:
        own = _outcome(_own(name), argv, tmp_path)
        assert _outcome(_composed(name), argv, tmp_path) == own, argv
    if registered == "synthetic providers" and name == "config":
        out = _outcome(_composed(name), ["quota", "--help"], tmp_path)[1]
        assert "{example-provider,example-store}" in out


def _signature(function: Callable[..., None]) -> tuple[str, ...]:
    code = function.__code__
    return code.co_varnames[: code.co_argcount + code.co_kwonlyargcount]


@pytest.mark.parametrize("name", list(OWN))
def test_a_composed_command_takes_its_own_command_s_arguments(name: str) -> None:
    """The dispatcher passes only ``argv``; ``environ`` reaches the command too, for callers."""
    command: Callable[..., None] = getattr(composed, dispatcher._COMMANDS[name][1])
    assert _signature(command) == ("argv", "environ") == _signature(OWN[name])[:2]


def test_a_composed_command_passes_its_environment_on(
    tmp_path: Path, no_services: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[list[str] | None, Mapping[str, str] | None]] = []

    def record(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
        calls.append((argv, environ))

    monkeypatch.setattr(tidb, "main", record)
    environ = {"TIDB_HOST": "tidb.example.invalid"}
    composed.tidb_main(["check"], environ=environ)
    assert calls == [(["check"], environ)]
