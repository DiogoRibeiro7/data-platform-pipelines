"""The ``data-platform-pipelines`` command: lazy dispatch, help and unknown commands."""

from __future__ import annotations

import importlib
import importlib.metadata
import subprocess
import sys
import types

import pytest

from data_platform_pipelines.cli import main as cli

PACKAGE = "data_platform_pipelines"


def test_every_command_names_a_function_of_this_package() -> None:
    for command, (module, function) in cli._COMMANDS.items():
        assert module.startswith(f"{PACKAGE}."), command
        assert callable(getattr(importlib.import_module(module), function)), command


def test_importing_the_dispatcher_imports_no_command() -> None:
    modules = sorted({module for module, _ in cli._COMMANDS.values()})
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys\n"
            "import data_platform_pipelines.cli.main\n"
            "loaded = [name for name in sys.argv[1:] if name in sys.modules]\n"
            "assert not loaded, loaded\n",
            *modules,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_without_a_command_it_prints_the_help_and_the_commands(
    capsys: pytest.CaptureFixture[str],
) -> None:
    cli.main([])
    output = capsys.readouterr().out
    assert output.startswith("usage: data-platform-pipelines")
    words = " ".join(output.split())  # argparse wraps the epilog to the terminal's width
    assert f"Commands: {', '.join(sorted(cli._COMMANDS)) or 'none yet'}." in words


def test_an_unknown_command_exits_non_zero_and_says_so(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as stopped:
        cli.main(["no-such-command", "--flag", "value"])
    assert stopped.value.code == 2
    error = capsys.readouterr().err
    assert "data-platform-pipelines: error: unknown command 'no-such-command'." in error
    assert error.rstrip().endswith(".")


def test_a_command_is_imported_when_it_runs_and_gets_every_remaining_argument(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str] | None] = []
    module = types.ModuleType("example_commands")
    module.__dict__["run"] = calls.append
    monkeypatch.setitem(sys.modules, "example_commands", module)
    monkeypatch.setitem(cli._COMMANDS, "example", ("example_commands", "run"))
    cli.main(["example", "--source", "a b", "--dry-run", "positional"])
    assert calls == [["--source", "a b", "--dry-run", "positional"]]


def test_the_console_script_and_python_m_run_the_dispatcher() -> None:
    (entry,) = importlib.metadata.entry_points(
        group="console_scripts", name="data-platform-pipelines"
    )
    assert entry.value == "data_platform_pipelines.cli.main:main"
    result = subprocess.run(
        [sys.executable, "-m", "data_platform_pipelines.cli.main", "no-such-command"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2
    assert "unknown command 'no-such-command'" in result.stderr
