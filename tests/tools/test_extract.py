"""``tools/extract.py`` on the fixture tree in ``tests/tools/fixtures``, without the lab mirror.

The fixture is a fictional source package (``example_lab``) moving into a fictional target
(``example_pipelines``), laid out as the lab is: alias modules of both import forms, re-exporting
packages, a module that stays behind, a module that loads packaged SQL, and test files that patch
through dotted paths. ``expected/`` holds the copies the tool must write, byte for byte.
"""

from __future__ import annotations

import dataclasses
import shutil
import subprocess
import sys
from pathlib import Path

import extract
import pytest

FIXTURES = Path(__file__).resolve().parent / "fixtures"
LAB = FIXTURES / "lab"
EXPECTED = FIXTURES / "expected"
REPOSITORY = Path(__file__).resolve().parents[2]
PACKAGE = "example_pipelines"
REPORT = "python/src/example_lab/widgets/report.py"
LEGACY = "python/src/example_lab/widgets/legacy.py"
UNCOVERED = "not covered by [aliases], [moves] or [equivalents]"
LOAD = '    return resources.files("{}").joinpath("sql", name).read_text("utf-8")'


def _text(path: Path) -> str:
    """A fixture file's text with LF line endings, as Git stores it."""
    return path.read_bytes().decode("utf-8").replace("\r\n", "\n")


@pytest.fixture
def module_map() -> extract.ModuleMap:
    return extract.ModuleMap.load(FIXTURES / "module_map.toml")


@pytest.fixture
def extraction(module_map: extract.ModuleMap, tmp_path: Path) -> extract.Extraction:
    return extract.Extraction(module_map, extract.DirTree(LAB), tmp_path, PACKAGE)


def _module_copy(extraction: extract.Extraction) -> extract.Copy:
    copy, *_ = extraction.plan_module("example_lab.widgets.report")
    assert extraction.errors == []
    return copy


def _verify(extraction: extract.Extraction, copy: extract.Copy, text: str) -> extract.Verdict:
    assert copy.rewritten is not None and copy.context is not None
    source = _text(LAB / copy.source_path)
    labels = (copy.source_path, copy.target_path)
    return extract.verify(source, text, copy.rewritten, extraction.resolver, copy.context, labels)


# --------------------------------------------------------------------------- aliases


def test_the_alias_scan_reads_both_import_forms_and_nothing_else(
    module_map: extract.ModuleMap,
) -> None:
    """``import x as _m`` and ``from x import y as _m``; a mere mention is not an alias."""
    aliases = extract.scan_aliases(extract.DirTree(LAB), module_map)
    assert aliases == {
        "example_lab.arguments": "data_platform_core.arguments",
        "example_lab.observability.textfile": "data_platform_core.observability.textfile",
        "example_lab.storage.local": "data_platform_connectors.object_storage.local",
        "example_lab.storage.s3": "data_platform_connectors.object_storage.s3",
    }
    assert aliases == dict(module_map.aliases)
    assert extract.alias_target("import sys\nsys.modules[__name__] = make()\n") is None
    assert extract.alias_target("import sys\nimport a.b\nsys.modules[__name__] = a\n") == "a"


def test_the_alias_table_is_rendered_and_replaced_in_place(module_map: extract.ModuleMap) -> None:
    body = extract.render_aliases(module_map.aliases, "fixture")
    text = _text(FIXTURES / "module_map.toml")
    assert extract.replace_aliases(text, body) == text
    replaced = extract.replace_aliases(
        "[source]\n\n[aliases]\nold = 1\n\n[moves]\n", ["# n", "a = 1"]
    )
    assert replaced == "[source]\n\n[aliases]\n# n\na = 1\n\n[moves]\n"


# --------------------------------------------------------------------------- resolution


def test_imports_resolve_through_aliases_moves_equivalents_and_re_exports(
    module_map: extract.ModuleMap,
) -> None:
    tree = extract.DirTree(LAB)
    modules = extract.source_modules(tree, module_map)
    resolver = extract.Resolver(module_map, tree, modules)
    resolution = extract.Resolution
    assert resolver.from_import("example_lab.storage", "S3BlobStore") == resolution(
        "data_platform_connectors.object_storage.s3",
        "S3BlobStore",
        False,
        "re-exported by example_lab.storage",
    )
    assert resolver.from_import("example_lab.observability", "RunMetadata") == resolution(
        "data_platform_core.observability",
        "RunMetadata",
        False,
        "re-exported by example_lab.observability",
    )
    assert resolver.from_import("example_lab.widgets", "report_cli") == resolution(
        "example_pipelines.reports", "cli", True, "move"
    )
    assert resolver.from_import("example_lab.cli.main", "main") == resolution(
        "example_pipelines.cli.main", "main", False, "equivalent"
    )
    assert resolver.from_import("example_lab.stays.here", "helper") is None
    assert resolver.from_import("example_lab.storage", "missing") is None
    assert (
        resolver.dotted("example_lab.storage.s3.S3BlobStore.from_boto3")
        == "data_platform_connectors.object_storage.s3.S3BlobStore.from_boto3"
    )
    assert resolver.dotted("example_lab.widgets.report") == "example_pipelines.reports.report"
    assert resolver.dotted("example_lab.stays.here.helper") is None
    assert resolver.dotted("example_lab") is None
    both = dataclasses.replace(
        module_map, moves={**module_map.moves, "example_lab.storage.s3": "example_pipelines.s3"}
    )
    first = extract.Resolver(both, tree, modules).module("example_lab.storage.s3")
    assert first == "data_platform_connectors.object_storage.s3", "aliases come first"


# --------------------------------------------------------------------------- move


def test_move_rewrites_imports_and_resource_strings_and_copies_the_sql(
    extraction: extract.Extraction,
) -> None:
    module, *resources = extraction.plan_module("example_lab.widgets.report")
    assert extraction.errors == []
    assert module.target_path == "src/example_pipelines/reports/report.py"
    assert module.data.decode("utf-8") == _text(EXPECTED / module.target_path)
    assert [(item.source_path, item.target_path, item.data) for item in resources] == [
        (
            "python/src/example_lab/widgets/sql/report.sql",
            "src/example_pipelines/reports/sql/report.sql",
            b"SELECT 'report' AS name;\n",
        )
    ]


def test_a_module_without_source_imports_is_copied_byte_for_byte(
    extraction: extract.Extraction,
) -> None:
    copy = extraction.plan_file("scripts/tool.py")
    assert copy is not None and extraction.errors == []
    assert copy.data == (LAB / "scripts" / "tool.py").read_bytes().replace(b"\r\n", b"\n")
    assert copy.rewritten is not None and copy.rewritten.changes == []
    assert extract.provenance_row(copy) == (
        "| `scripts/tool.py` | `scripts/tool.py` | copied byte-for-byte |"
    )


def test_every_uncovered_import_is_listed_and_stops_the_copy(
    extraction: extract.Extraction,
) -> None:
    extraction.plan_module("example_lab.widgets.legacy")
    assert extraction.errors == [
        f"{LEGACY}: line 5: `from example_lab.stays.here import helper`: {UNCOVERED}",
        f"{LEGACY}: line 8: `import example_lab.widgets.helpers` binds `example_lab` itself",
        f"{LEGACY}: line 12: the resource package 'example_lab.stays' is not this module's own "
        "package; move those resources by hand",
        f"{LEGACY}: line 13: the dynamic import of example_lab.stays.here: {UNCOVERED}",
    ]


def test_the_copy_reports_what_it_left_and_what_is_missing(
    extraction: extract.Extraction,
) -> None:
    copies = extraction.plan_module("example_lab.widgets.report")
    extraction.finish(copies, force=False)
    assert copies[0].warnings == [
        "line 3 still names `example_lab`: "
        "Rendering is described in :mod:`example_lab.widgets.helpers`.",
        'line 25 still names `example_lab`: LABEL = "example_lab"',
        "it imports `example_pipelines.reports.helpers`, which is not here yet (moved by P1)",
        "`src/example_pipelines/reports/__init__.py` does not exist",
        "`src/example_pipelines/__init__.py` does not exist",
    ]


def test_an_existing_file_with_other_content_is_not_replaced_without_force(
    extraction: extract.Extraction, tmp_path: Path
) -> None:
    target = tmp_path / "src" / "example_pipelines" / "reports" / "report.py"
    target.parent.mkdir(parents=True)
    target.write_text("other\n", encoding="utf-8")
    copies = extraction.plan_module("example_lab.widgets.report")
    extraction.finish(copies, force=False)
    assert extraction.errors == [
        "src/example_pipelines/reports/report.py exists with other content; "
        "pass --force to replace it"
    ]
    extraction.errors.clear()
    extraction.finish(copies, force=True)
    assert extraction.errors == []


# --------------------------------------------------------------------------- tests


def test_tests_rewrites_imports_patch_targets_and_module_paths(
    extraction: extract.Extraction,
) -> None:
    copy = extraction.plan_test("python/tests/check_report.py")
    assert copy is not None and extraction.errors == []
    assert copy.target_path == "tests/check_report.py"
    assert copy.data.decode("utf-8") == _text(EXPECTED / "tests" / "check_report.py")


def test_an_unmapped_patch_target_stops_the_copy(
    module_map: extract.ModuleMap, tmp_path: Path
) -> None:
    lab = tmp_path / "lab"
    shutil.copytree(LAB, lab)
    (lab / "python" / "tests" / "check_stays.py").write_text(
        "from unittest import mock\n\n\n"
        '@mock.patch("example_lab.stays.here.helper")\n'
        "def test_helper(helper: mock.Mock) -> None:\n"
        '    assert "example_lab.stays.here" != "x"\n',
        encoding="utf-8",
    )
    extraction = extract.Extraction(module_map, extract.DirTree(lab), tmp_path, PACKAGE)
    copy = extraction.plan_test("python/tests/check_stays.py")
    assert extraction.errors == [
        f"python/tests/check_stays.py: line 4: the patch target example_lab.stays.here.helper: "
        f"{UNCOVERED}"
    ]
    assert copy is not None and copy.rewritten is not None
    assert copy.rewritten.warnings == [
        'line 4 still names `example_lab`: @mock.patch("example_lab.stays.here.helper")',
        'line 6 still names `example_lab`: assert "example_lab.stays.here" != "x"',
    ]


def test_a_helper_from_another_test_file_needs_support_or_that_file(
    module_map: extract.ModuleMap, tmp_path: Path
) -> None:
    helper = "imports helpers from the test module `check_helpers`"
    tree = extract.DirTree(LAB)

    alone = extract.Extraction(module_map, tree, tmp_path, PACKAGE)
    copy = alone.plan_test("python/tests/check_report.py")
    assert copy is not None
    alone.finish([copy], force=False)
    assert [warning for warning in copy.warnings if helper in warning] == [
        "line 6 imports helpers from the test module `check_helpers`, which is not here: move "
        "them to tests/support/ and map it in [test_support], or copy that test file too"
    ]

    together = extract.Extraction(module_map, tree, tmp_path, PACKAGE)
    copies = [
        together.plan_test(path)
        for path in together.test_paths(["check_report", "check_helpers.py"])
    ]
    planned = [copy for copy in copies if copy is not None]
    together.finish(planned, force=False)
    assert not [warning for copy in planned for warning in copy.warnings if helper in warning]

    supported = dataclasses.replace(module_map, test_support={"check_helpers": "support.helpers"})
    mapped = extract.Extraction(supported, tree, tmp_path, PACKAGE)
    copy = mapped.plan_test("python/tests/check_report.py")
    assert copy is not None
    mapped.finish([copy], force=False)
    text = copy.data.decode("utf-8")
    assert "from support.helpers import make_store\n" in text
    assert "check_helpers" not in text
    assert not [warning for warning in copy.warnings if helper in warning]
    assert copy.verdict is not None and copy.verdict.ok


# --------------------------------------------------------------------------- normalised diff


def test_normalise_reduces_each_run_of_imports_to_sorted_bindings() -> None:
    source = '"""Doc."""\n\nimport os\nfrom a import (\n    b as c,\n    d,\n)\n\n\nx = 1\n'
    assert extract.normalise(source) == [
        '"""Doc."""',
        "",
        "from a import b as c",
        "from a import d",
        "import os",
        "",
        "x = 1",
        "",
    ]


def test_the_normalised_diff_changes_only_import_lines_and_mapped_strings(
    extraction: extract.Extraction,
) -> None:
    copies = extraction.plan_module("example_lab.widgets.report")
    extraction.finish(copies, force=False)
    verdict = copies[0].verdict
    assert verdict is not None and verdict.ok and verdict.unexpected == []
    changed = [line for line in verdict.diff[2:] if line[:1] in "+-"]
    assert changed == [
        "-from example_lab.arguments import ArgumentError",
        "-from example_lab.storage import BlobStore",
        "-from example_lab.observability import RunMetadata",
        "-from example_lab.storage import S3BlobStore",
        "-from example_lab.arguments import SafeParser",
        "+from data_platform_core.arguments import ArgumentError",
        "+from data_platform_connectors.object_storage.local import BlobStore",
        "+from data_platform_core.observability import RunMetadata",
        "+from data_platform_connectors.object_storage.s3 import S3BlobStore",
        "+from data_platform_core.arguments import SafeParser",
        "-from example_lab.widgets import helpers",
        "+from example_pipelines.reports import helpers",
        "-from example_lab.widgets.helpers import render",
        "+from example_pipelines.reports.helpers import render",
        "-from example_lab.widgets.helpers import summarise as summary",
        "-from example_lab.observability import textfile",
        "+from example_pipelines.reports.helpers import summarise as summary",
        "+from data_platform_core.observability import textfile",
        "-    from example_lab.storage.local import LocalBlobStore",
        "+    from data_platform_connectors.object_storage.local import LocalBlobStore",
        "-" + LOAD.format("example_lab.widgets"),
        "+" + LOAD.format("example_pipelines.reports"),
        "-    import example_lab.storage.s3 as s3_module",
        "+    import data_platform_connectors.object_storage.s3 as s3_module",
        '-    module = import_module("example_lab.widgets.helpers")',
        '+    module = import_module("example_pipelines.reports.helpers")',
    ]


def test_the_diff_still_holds_after_ruff_sorts_and_formats_the_copy(
    extraction: extract.Extraction, tmp_path: Path
) -> None:
    pytest.importorskip("ruff")
    copy = _module_copy(extraction)
    path = tmp_path / copy.target_path
    path.parent.mkdir(parents=True)
    path.write_bytes(copy.data)
    (tmp_path / "ruff.toml").write_text(
        'line-length = 100\nsrc = ["src"]\n\n[lint]\nselect = ["I"]\n', encoding="utf-8"
    )
    for command in (["check", "--fix", "--quiet"], ["format", "--quiet"]):
        subprocess.run(
            [sys.executable, "-m", "ruff", *command, str(path)], cwd=tmp_path, check=True
        )
    formatted = path.read_bytes().decode("utf-8").replace("\r\n", "\n")
    assert formatted != copy.data.decode("utf-8"), "Ruff regrouped the imports"
    verdict = _verify(extraction, copy, formatted)
    assert verdict.ok, "\n".join(verdict.unexpected)


@pytest.mark.parametrize(
    ("old", "new", "shown"),
    [
        ('QUERY = "report.sql"', 'QUERY = "other.sql"', '+QUERY = "other.sql"'),
        (
            "from data_platform_connectors.object_storage.s3 import S3BlobStore",
            "from data_platform_connectors.object_storage.local import S3BlobStore",
            "+from data_platform_connectors.object_storage.local import S3BlobStore",
        ),
        (
            'resources.files("example_pipelines.reports")',
            'resources.files("example_lab.widgets")',
            "+" + LOAD.format("example_lab.widgets"),
        ),
        ("    module = import_module", "    module = __import__", "+    module = __import__("),
        ("from typing import TYPE_CHECKING\n", "", "-from typing import TYPE_CHECKING"),
    ],
)
def test_the_diff_catches_any_other_change(
    extraction: extract.Extraction, old: str, new: str, shown: str
) -> None:
    copy = _module_copy(extraction)
    text = copy.data.decode("utf-8")
    assert old in text
    verdict = _verify(extraction, copy, text.replace(old, new, 1))
    assert not verdict.ok
    assert any(line.startswith(shown) for line in verdict.unexpected), verdict.unexpected


def test_render_from_wraps_long_imports_as_ruff_does() -> None:
    assert extract.render_from("a.b", ["c", "d as e"], "") == "from a.b import c, d as e"
    module = "m" * 70
    assert extract.render_from(module, ["first", "second as other"], "    ") == (
        f"from {module} import (\n        first,\n        second as other,\n    )"
    )


# --------------------------------------------------------------------------- provenance


def test_the_provenance_rows_name_every_rewrite_and_resource(
    extraction: extract.Extraction,
) -> None:
    rows = [
        extract.provenance_row(copy)
        for copy in extraction.plan_module("example_lab.widgets.report")
    ]
    assert rows == [
        "| `src/example_pipelines/reports/report.py` | `python/src/example_lab/widgets/report.py` "
        "| copied; rewritten: the import statements at lines 11-15, 21, 33 "
        "(`example_lab.arguments` -> `data_platform_core.arguments`; "
        "`example_lab.observability` (names it re-exports) -> `data_platform_core.observability`; "
        "`example_lab.storage` (names it re-exports) -> "
        "`data_platform_connectors.object_storage.local`, "
        "`data_platform_connectors.object_storage.s3`; "
        "`example_lab.widgets` -> `example_pipelines.reports`; "
        "`example_lab.widgets.helpers` -> `example_pipelines.reports.helpers`; "
        "`example_lab.storage.local` -> `data_platform_connectors.object_storage.local`; "
        "`example_lab.storage.s3` -> `data_platform_connectors.object_storage.s3`); "
        "the resource package string at line 28 (`example_lab.widgets` -> "
        "`example_pipelines.reports`); the dynamic import at line 35 "
        "(`example_lab.widgets.helpers` -> `example_pipelines.reports.helpers`). "
        "Nothing else changed |",
        "| `src/example_pipelines/reports/sql/report.sql` "
        "| `python/src/example_lab/widgets/sql/report.sql` | copied byte-for-byte; "
        "`example_pipelines.reports.report` loads it through `importlib.resources` |",
    ]


# --------------------------------------------------------------------------- command line


def _git_mirror(tmp_path: Path) -> Path:
    """The fixture tree committed to a fresh repository, with LF line endings."""
    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    mirror = tmp_path / "mirror"
    shutil.copytree(LAB, mirror)
    for path in mirror.rglob("*"):
        if path.is_file():
            path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n"))
    settings = ["-c", "core.autocrlf=false", "-c", "user.name=Example"]
    settings += ["-c", "user.email=example@example.com", "-c", "commit.gpgsign=false"]
    for arguments in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "fixture"]):
        subprocess.run(["git", *settings, "-C", str(mirror), *arguments], check=True)
    return mirror


def test_the_command_line_against_a_git_mirror(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mirror = _git_mirror(tmp_path)
    root = tmp_path / "target"
    root.mkdir()

    def run(command: str, *arguments: str) -> int:
        common = ["--mirror", str(mirror), "--commit", "HEAD"]
        if command != "aliases":
            common += ["--package", PACKAGE]
        start = ["--map", str(FIXTURES / "module_map.toml"), "--root", str(root)]
        return extract.main([*start, command, *common, *arguments])

    assert run("aliases", "--check") == 0
    assert run("check") == 0
    capsys.readouterr()

    assert run("move", "widgets.legacy") == 1
    assert "line 5: `from example_lab.stays.here import helper`" in capsys.readouterr().err
    assert not any(root.iterdir()), "nothing is written when an import is not covered"

    assert run("move", "--dry-run", "--group", "P1") == 0
    assert not any(root.iterdir())
    capsys.readouterr()

    assert run("move", "--group", "P1") == 0
    output = capsys.readouterr().out
    report = root / "src" / "example_pipelines" / "reports" / "report.py"
    assert report.read_bytes().decode("utf-8") == _text(
        EXPECTED / "src/example_pipelines/reports/report.py"
    )
    assert (root / "src/example_pipelines/reports/sql/report.sql").is_file()
    assert not (root / "src/example_pipelines/reports/sql/unused.sql").exists()
    assert output.count("Verified:") == 3
    assert (
        "| `src/example_pipelines/reports/report.py` | `python/src/example_lab/widgets/report.py` |"
        in output
    )

    assert run("diff", "widgets.report") == 0
    assert "Verified:" in capsys.readouterr().out
    report.write_bytes(report.read_bytes().replace(b'"report.sql"', b'"other.sql"'))
    assert run("diff", "widgets.report") == 1
    assert "NOT VERIFIED" in capsys.readouterr().out
    assert run("move", "widgets.report") == 1
    assert "exists with other content" in capsys.readouterr().err

    assert run("tests", "check_report.py", "check_helpers") == 0
    assert (root / "tests" / "check_report.py").read_bytes().decode("utf-8") == _text(
        EXPECTED / "tests" / "check_report.py"
    )
    assert run("files", "--group", "P1") == 0
    assert (root / "configs" / "example.json").read_bytes() == b'{"example": true}\n'


# --------------------------------------------------------------------------- the real map


def test_the_pipelines_module_map_follows_the_plan() -> None:
    real = extract.ModuleMap.load(REPOSITORY / "tools" / "module_map.toml")
    assert (real.repository, real.package) == (
        "https://github.com/DiogoRibeiro7/data-platform-lab",
        "data_platform_lab",
    )
    assert len(real.aliases) == 31
    assert all(
        target.startswith(("data_platform_core.", "data_platform_connectors."))
        for target in real.aliases.values()
    )
    equivalents = dict(real.equivalents)
    assert equivalents.pop("data_platform_lab.cli.main") == "data_platform_pipelines.cli.main"
    # P6-9 imports the research archive and generic curation from data-platform-lakehouse.
    assert len(equivalents) == 8
    assert all(target.startswith("data_platform_lakehouse.") for target in equivalents.values())
    assert len(real.moves) == 68 and len(real.files) == 17
    assert all(target.startswith("data_platform_pipelines.") for target in real.moves.values())
    assert set(real.move_groups.values()) == {
        "P6-1",
        "P6-2",
        "P6-3",
        "P6-4",
        "P6-5a",
        "P6-5b",
        "P6-6",
        "P6-7",
        "P6-8",
        "P6-9",
    }
    # Of the research package and generic curation, which went to the lakehouse, only the model
    # definitions and archive adapters, domain code, move here.
    lakehouse = ("data_platform_lab.research.", "data_platform_lab.curation.generic")
    assert {name for name in real.moves if name.startswith(lakehouse)} == {
        "data_platform_lab.research.definitions",
        "data_platform_lab.research.adapters",
        "data_platform_lab.research.adapters_cli",
    }
    packages = {target.rpartition(".")[0] for target in real.moves.values()}
    missing = {
        package
        for package in packages
        if not (REPOSITORY / "src" / package.replace(".", "/") / "__init__.py").is_file()
    }
    assert missing == set()
