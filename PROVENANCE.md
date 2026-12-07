# Provenance

This repository starts with a fresh history
([ADR 0003](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0003-extraction-without-history-rewrite.md)).
Every extracted file comes from one commit of the source repository, whose full history stays
there unmodified.

- Source repository: <https://github.com/DiogoRibeiro7/data-platform-lab>
- Source commit: set by the first extraction pull request
- Licence: MIT, with the source repository's copyright notice ([LICENSE](LICENSE))
- Depends on: `data-platform-core` `v0.2.0` and `data-platform-connectors` `v0.1.0`, the tags
  that the lab itself requires, so an import of a lab module that is an alias of a core or
  connectors module names the same code here.

Treatments:

- **copied** - the file is byte-for-byte the original except where `tools/extract.py` rewrote
  it, as its row says: import statements of `data_platform_lab` modules, the package strings of
  `importlib.resources` calls, the module names of `importlib.import_module` calls and, in test
  files, the dotted strings that name lab modules (patch targets); and where Ruff then sorted the
  imports. The pull request that copies a file shows the tool's normalised diff for it;
- **copied byte-for-byte** - the file is the original, unchanged;
- **adapted** - derived from the original, with the changes described;
- **new** - written for this repository.

Import mapping: [`tools/module_map.toml`](tools/module_map.toml), which every copy follows.
`[aliases]` lists the lab modules that the lab already re-exports from core or connectors, as
generated from the source commit; `[moves]` lists the lab modules that moved here, by pull request;
`[equivalents]` the lab modules replaced here without being copied.

Each extraction pull request adds its rows, as `tools/extract.py` prints them, under its own
heading below, so that parallel pull requests never edit the same lines.

## P6-0 Scaffold

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `pyproject.toml`, `poetry.lock` | - | new; the version constraints of the dependencies and extras, and the locked DuckDB (2.0.1) and pyarrow (26.0.1), are those of the lab's `python/pyproject.toml` and `python/poetry.lock` |
| `src/data_platform_pipelines/__init__.py` and the `__init__.py` of `registry`, `orchestration`, `serving`, `gdp_resilience`, `ons_pay`, `ons_pay/monitoring`, `promotion`, `economic_dashboard` and `cli` | - | new: a docstring each, nothing else |
| `src/data_platform_pipelines/py.typed` | - | new: PEP 561 marker |
| `src/data_platform_pipelines/cli/main.py` | - | new: a lazy dispatcher with an empty command table, which stands for the lab's `python/src/data_platform_lab/cli/main.py` (`[equivalents]`); the commands that the extraction pull requests add keep the lab's names |
| `tests/support/__init__.py` | - | new: the package for helpers that the lab's test files import from one another |
| `tests/test_cli.py`, `tests/test_dependency_boundary.py`, `tests/test_package.py` | - | new |
| `tools/extract.py`, `tools/module_map.toml`, `tests/tools/test_extract.py` | - | new; the `[aliases]` table is generated from the source commit |
| `tests/tools/fixtures/` | - | new: a fictional source tree and the copies the tool must make of it |
| `.github/workflows/ci.yml`, `.github/workflows/secret-scan.yml`, `.gitleaks.toml` | - | new, after `data-platform-connectors` |
| `.github/workflows/integration.yml` | - | new |
| `README.md`, `CHANGELOG.md`, `PROVENANCE.md` | - | new |

## P6-1 Foundations

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-2 GDP data path

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-3 GDP serving and deploy

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-4 ONS refresh and monitoring

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-5a ONS publication

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-5b ONS serving and releases

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-6 ONS alerting

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-7 Promotion

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-8 Economic dashboard

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-9 Research refresh

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-10 Composed CLI

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-D Docs

| File here | Original path at the source commit | Treatment |
|---|---|---|
