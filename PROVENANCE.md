# Provenance

This repository starts with a fresh history
([ADR 0003](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0003-extraction-without-history-rewrite.md)).
Every extracted file comes from one commit of the source repository, whose full history stays
there unmodified.

- Source repository: <https://github.com/DiogoRibeiro7/data-platform-lab>
- Source commit: [`3c77d3129c0fd0676b63c0ffa518bc9b7d261211`](https://github.com/DiogoRibeiro7/data-platform-lab/tree/3c77d3129c0fd0676b63c0ffa518bc9b7d261211)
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
| `src/data_platform_pipelines/registry/handoff.py` | `python/src/data_platform_lab/ingestion/registry_handoff.py` | copied; rewritten: the import statement at line 23 (`data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`, `data_platform_connectors.object_storage.s3`). Nothing else changed |
| `src/data_platform_pipelines/registry/fetch.py` | `python/src/data_platform_lab/ingestion/registry_fetch.py` | copied; rewritten: the import statements at lines 20, 30 (`data_platform_lab.ingestion.registry_handoff` -> `data_platform_pipelines.registry.handoff`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`). Nothing else changed |
| `src/data_platform_pipelines/registry/cli.py` | `python/src/data_platform_lab/ingestion/registry_cli.py` | copied; rewritten: the import statements at lines 10-11, 16-17 (`data_platform_lab.arguments` -> `data_platform_core.arguments`; `data_platform_lab.ingestion.registry_fetch` -> `data_platform_pipelines.registry.fetch`; `data_platform_lab.ingestion.registry_handoff` -> `data_platform_pipelines.registry.handoff`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`, `data_platform_connectors.object_storage.s3`). Nothing else changed |
| `src/data_platform_pipelines/orchestration/run_guard.py` | `python/src/data_platform_lab/orchestration/local_run_guard.py` | copied byte-for-byte |
| `src/data_platform_pipelines/serving/postgres_service.py` | `python/src/data_platform_lab/serving/postgres_service.py` | copied; rewritten: the resource package string at line 131 (`data_platform_lab.serving` -> `data_platform_pipelines.serving`); adapted: the module docstring (line 6) names the publisher's table definitions where they move, `data_platform_pipelines.ons_pay.publish_sinks.postgres_service_tables` (P6-5a), instead of the lab's `data_platform_lab.serving.publish_sinks`. Nothing else changed |
| `src/data_platform_pipelines/serving/sql/0001_curated_dataset_service.sql` | `python/src/data_platform_lab/serving/sql/0001_curated_dataset_service.sql` | copied byte-for-byte; `data_platform_pipelines.serving.postgres_service` loads it through `importlib.resources` |
| `src/data_platform_pipelines/serving/postgres_service_cli.py` | `python/src/data_platform_lab/serving/postgres_service_cli.py` | copied; rewritten: the import statements at lines 10-13 (`data_platform_lab.arguments` -> `data_platform_core.arguments`; `data_platform_lab.config.neon` -> `data_platform_connectors.relational.postgresql.neon`; `data_platform_lab.serving.postgres_service` -> `data_platform_pipelines.serving.postgres_service`). Nothing else changed |
| `scripts/registry_ingest_inputs.py` | `scripts/registry_ingest_inputs.py` | copied byte-for-byte |
| `tests/test_registry_handoff_ingestion.py` | `python/tests/test_registry_handoff_ingestion.py` | copied; rewritten: the import statements at lines 15-16, 21 (`data_platform_lab.cli.main` -> `data_platform_pipelines.cli.main`; `data_platform_lab.ingestion.registry_handoff` -> `data_platform_pipelines.registry.handoff`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`, `data_platform_connectors.object_storage.s3`); adapted: `test_rejects_symlink_escaping_checkout` skips where symlinks cannot be created (Windows without the privilege), as the lab's run-guard tests do. Nothing else changed |
| `tests/test_registry_ingest_inputs.py` | `python/tests/test_registry_ingest_inputs.py` | adapted: the script is found at `parents[1]`, not `parents[2]`, because `tests/` is at the repository root here. Nothing else changed |
| `tests/test_local_run_guard.py` | `python/tests/test_local_run_guard.py` | copied; rewritten: the import statement at line 18 (`data_platform_lab.orchestration` -> `data_platform_pipelines.orchestration`); adapted: the child process's source string imports `data_platform_pipelines.orchestration.run_guard`, and two type-only changes let `mypy --strict` pass on Linux and Windows (the lab type-checks `src` only): `getattr(subprocess, "CREATE_NO_WINDOW", 0)` and a local `stdout` binding for the reader thread. Nothing else changed |
| `tests/test_lab_compatibility_registry.py` | - | new: receipts, HTTP requests and refusals of the registry handoff and fetch, the `registry-ingest` reports, guard files, the dataset service's migration digests, statements and reports, and the ingest inputs' inventory and cache, compared with values frozen by running the same scenario code on the lab at the source commit |
| `tests/test_postgres_service.py` | - | new: a smoke test of the packaged migration, the `postgres-service` preview and its refusals, offline |
| `src/data_platform_pipelines/cli/main.py`, `tests/test_dependency_boundary.py`, `.github/workflows/ci.yml`, `README.md`, `CHANGELOG.md` | - | new in P6-0; this pull request fills its sections: the `registry-ingest` and `postgres-service` commands, psycopg paired with the two dataset-service modules, the wheel check of the migration digest and both commands, and the module and extra tables. The boundary test's example refusals are checked against no pairs (`violations(source, module, {})`), since the modules they name are paired with drivers as they arrive |

## P6-2 GDP data path

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_pipelines/gdp_resilience/bronze.py` | `python/src/data_platform_lab/ingestion/gdp_resilience_batch.py` | copied; rewritten: the import statements at lines 18, 23-24 (`data_platform_lab.ingestion.registry_fetch` -> `data_platform_pipelines.registry.fetch`; `data_platform_lab.ingestion.registry_handoff` -> `data_platform_pipelines.registry.handoff`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`, `data_platform_connectors.object_storage.s3`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/decode.py` | `python/src/data_platform_lab/curation/gdp_silver_decode.py` | copied byte-for-byte |
| `src/data_platform_pipelines/gdp_resilience/silver.py` | `python/src/data_platform_lab/curation/gdp_silver.py` | copied; rewritten: the import statements at lines 18, 30, 35-36 (`data_platform_lab.curation.gdp_silver_decode` -> `data_platform_pipelines.gdp_resilience.decode`; `data_platform_lab.ingestion.gdp_resilience_batch` -> `data_platform_pipelines.gdp_resilience.bronze`; `data_platform_lab.ingestion.registry_handoff` -> `data_platform_pipelines.registry.handoff`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/silver_cli.py` | `python/src/data_platform_lab/curation/gdp_silver_cli.py` | copied; rewritten: the import statements at lines 9-10 (`data_platform_lab.curation.gdp_silver` -> `data_platform_pipelines.gdp_resilience.silver`; `data_platform_lab.ingestion.gdp_resilience_batch` -> `data_platform_pipelines.gdp_resilience.bronze`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/gold.py` | `python/src/data_platform_lab/curation/gdp_gold.py` | copied; rewritten: the import statements at lines 16, 26-27 (`data_platform_lab.curation.gdp_silver` -> `data_platform_pipelines.gdp_resilience.silver`; `data_platform_lab.curation.gdp_silver_decode` -> `data_platform_pipelines.gdp_resilience.decode`; `data_platform_lab.ingestion.gdp_resilience_batch` -> `data_platform_pipelines.gdp_resilience.bronze`); the resource package string at line 261 (`data_platform_lab.curation` -> `data_platform_pipelines.gdp_resilience`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/sql/gdp_gold_country_economy.sql` | `python/src/data_platform_lab/curation/sql/gdp_gold_country_economy.sql` | copied byte-for-byte; `data_platform_pipelines.gdp_resilience.gold` loads it through `importlib.resources` |
| `src/data_platform_pipelines/gdp_resilience/sql/gdp_gold_country_wealth.sql` | `python/src/data_platform_lab/curation/sql/gdp_gold_country_wealth.sql` | copied byte-for-byte; `data_platform_pipelines.gdp_resilience.gold` loads it through `importlib.resources` |
| `src/data_platform_pipelines/gdp_resilience/sql/gdp_gold_eurostat_concentration.sql` | `python/src/data_platform_lab/curation/sql/gdp_gold_eurostat_concentration.sql` | copied byte-for-byte; `data_platform_pipelines.gdp_resilience.gold` loads it through `importlib.resources` |
| `src/data_platform_pipelines/gdp_resilience/sql/gdp_gold_eurostat_sector.sql` | `python/src/data_platform_lab/curation/sql/gdp_gold_eurostat_sector.sql` | copied byte-for-byte; `data_platform_pipelines.gdp_resilience.gold` loads it through `importlib.resources` |
| `src/data_platform_pipelines/gdp_resilience/gold_cli.py` | `python/src/data_platform_lab/curation/gdp_gold_cli.py` | copied; rewritten: the import statement at line 9 (`data_platform_lab.curation.gdp_gold` -> `data_platform_pipelines.gdp_resilience.gold`). Nothing else changed |
| `configs/gdp-resilience-sources.json` | `configs/gdp-resilience-sources.json` | copied byte-for-byte |
| `tests/test_gdp_resilience_batch.py` | `python/tests/test_gdp_resilience_batch.py` | copied; rewritten: the import statements at lines 14-16, 21-23 (`data_platform_lab.cli.main` -> `data_platform_pipelines.cli.main`; `data_platform_lab.ingestion` -> `data_platform_pipelines.gdp_resilience`, `data_platform_pipelines.registry`; `data_platform_lab.ingestion.gdp_resilience_batch` -> `data_platform_pipelines.gdp_resilience.bronze`; `data_platform_lab.ingestion.registry_fetch` -> `data_platform_pipelines.registry.fetch`; `data_platform_lab.ingestion.registry_handoff` -> `data_platform_pipelines.registry.handoff`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`); adapted: the committed source inventory is found at `parents[1]`, not `parents[2]`, because `tests/` and `configs/` are at the repository root here, and a type-only annotation (`self.url: str`) lets `mypy --strict` pass (the lab type-checks `src` only). Nothing else changed |
| `tests/test_gdp_silver.py` | `python/tests/test_gdp_silver.py` | copied; rewritten: the import statements at lines 13-14, 22, 32 (`data_platform_lab.curation` -> `data_platform_pipelines.gdp_resilience`; `data_platform_lab.curation.gdp_silver` -> `data_platform_pipelines.gdp_resilience.silver`; `data_platform_lab.curation.gdp_silver_decode` -> `data_platform_pipelines.gdp_resilience.decode`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`). Nothing else changed |
| `tests/test_gdp_gold.py` | `python/tests/test_gdp_gold.py` | copied; rewritten: the import statements at lines 12, 19-20 (`data_platform_lab.curation.gdp_gold` -> `data_platform_pipelines.gdp_resilience.gold`; `data_platform_lab.curation.gdp_gold_cli` -> `data_platform_pipelines.gdp_resilience.gold_cli`; `data_platform_lab.curation.gdp_silver` -> `data_platform_pipelines.gdp_resilience.silver`); the patch target at line 66 (`data_platform_lab.curation.gdp_gold_cli.materialize_gold` -> `data_platform_pipelines.gdp_resilience.gold_cli.materialize_gold`); adapted: two type-only changes let `mypy --strict` pass (the lab type-checks `src` only): `from typing import Any` and the annotation `receipt: dict[str, Any]`. Nothing else changed |
| `tests/test_lab_compatibility_gdp.py` | - | new: the committed source inventory (53 objects, 8,518,600 bytes, read offline), the Bronze batch's plan, receipts, HTTP requests, stored objects and verified replay, the decoders' rows and refusals, the Silver receipts, Parquet bytes and refusals, the Gold vintage identity, SQL model digests, Parquet bytes, receipts and refusals, and the three commands' reports, compared with values frozen by running the same scenario code on the lab at the source commit. The lab's CI replay of the real objects needs the public registry over HTTPS and is not repeated here |
| `src/data_platform_pipelines/cli/main.py`, `tests/test_dependency_boundary.py`, `tests/test_cli.py`, `.github/workflows/ci.yml`, `README.md`, `CHANGELOG.md` | - | new in P6-0; this pull request fills its sections: the `gdp-resilience-ingest`, `gdp-resilience-silver` and `gdp-resilience-gold` commands, DuckDB paired with `gdp_resilience.silver` (which loads it; Gold uses Silver's connection), the wheel check of the Gold SQL digests, the three commands and DuckDB's lazy loading, and the module and extra tables. `tests/test_cli.py` compares the help epilog with whitespace collapsed, since argparse wraps the list of commands once it is longer than a line |

## P6-3 GDP serving and deploy

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_pipelines/gdp_resilience/postgres.py` | `python/src/data_platform_lab/serving/gdp_postgres.py` | copied; rewritten: the import statements at lines 18-20 (`data_platform_lab.curation.gdp_gold` -> `data_platform_pipelines.gdp_resilience.gold`; `data_platform_lab.curation.gdp_silver` -> `data_platform_pipelines.gdp_resilience.silver`; `data_platform_lab.serving.postgres_service` -> `data_platform_pipelines.serving.postgres_service`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/postgres_cli.py` | `python/src/data_platform_lab/serving/gdp_postgres_cli.py` | copied; rewritten: the import statement at line 12 (`data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/reader.py` | `python/src/data_platform_lab/serving/gdp_reader.py` | copied; rewritten: the import statement at line 17 (`data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/reader_api.py` | `python/src/data_platform_lab/serving/gdp_reader_api.py` | copied; rewritten: the import statement at line 9 (`data_platform_lab.serving.gdp_reader` -> `data_platform_pipelines.gdp_resilience.reader`); adapted: FastAPI, from the `serving` extra, is imported in `create_app` instead of at module level, so that the module imports without the extra (`tests/test_package.py`): the query types `Vintage`, `Year`, `Limit` and `Offset` are defined there, unchanged, as local names; `from __future__ import annotations` is dropped, so that FastAPI evaluates the endpoints' annotations in that scope; and the return annotation `"FastAPI"` names a `TYPE_CHECKING` import. The routes, responses and errors are the lab's (`tests/test_lab_compatibility_gdp_serving.py`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/reader_cli.py` | `python/src/data_platform_lab/serving/gdp_reader_cli.py` | copied; rewritten: the import statements at lines 9-10, 38, 53 (`data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`; `data_platform_lab.serving.gdp_reader` -> `data_platform_pipelines.gdp_resilience.reader`; `data_platform_lab.serving.gdp_reader_api` -> `data_platform_pipelines.gdp_resilience.reader_api`; `data_platform_lab.orchestration.gdp_deploy` -> `data_platform_pipelines.gdp_resilience.deploy`); adapted: `import fastapi` joins `import uvicorn` before the reader API is imported, with a comment, so that a missing `serving` extra is still refused with the lab's message before serving, as it was when the lab's `gdp_reader_api` imported FastAPI at import time. Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/deploy.py` | `python/src/data_platform_lab/orchestration/gdp_deploy.py` | copied; rewritten: the import statements at lines 18-19, 24-25, 31, 43-44 (`data_platform_lab.curation.gdp_gold` -> `data_platform_pipelines.gdp_resilience.gold`; `data_platform_lab.curation.gdp_silver` -> `data_platform_pipelines.gdp_resilience.silver`; `data_platform_lab.curation.gdp_silver_decode` -> `data_platform_pipelines.gdp_resilience.decode`; `data_platform_lab.ingestion.gdp_resilience_batch` -> `data_platform_pipelines.gdp_resilience.bronze`; `data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`; `data_platform_lab.serving.gdp_reader` -> `data_platform_pipelines.gdp_resilience.reader`; `data_platform_lab.storage` (names it re-exports) -> `data_platform_connectors.object_storage.local`, `data_platform_connectors.object_storage.s3`). Nothing else changed |
| `src/data_platform_pipelines/gdp_resilience/deploy_cli.py` | `python/src/data_platform_lab/orchestration/gdp_deploy_cli.py` | copied; rewritten: the import statements at lines 11, 21 (`data_platform_lab.orchestration.gdp_deploy` -> `data_platform_pipelines.gdp_resilience.deploy`; `data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`). Nothing else changed |
| `tests/test_gdp_postgres.py` | `python/tests/test_gdp_postgres.py` | copied; rewritten: the import statement at line 9 (`data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`). Nothing else changed |
| `tests/test_gdp_reader.py` | `python/tests/test_gdp_reader.py` | copied; rewritten: the import statements at lines 10-11, 67 (`data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`; `data_platform_lab.serving.gdp_reader` -> `data_platform_pipelines.gdp_resilience.reader`; `data_platform_lab.serving.gdp_reader_api` -> `data_platform_pipelines.gdp_resilience.reader_api`); adapted: a type-only `# type: ignore[misc]` at line 50 lets `mypy --strict` pass (the lab type-checks `src` only). Nothing else changed |
| `tests/test_gdp_deploy.py` | `python/tests/test_gdp_deploy.py` | copied; rewritten: the import statements at lines 10, 17 (`data_platform_lab.orchestration.gdp_deploy` -> `data_platform_pipelines.gdp_resilience.deploy`; `data_platform_lab.orchestration.gdp_deploy_cli` -> `data_platform_pipelines.gdp_resilience.deploy_cli`); the patch targets at lines 43, 114, 118 (`data_platform_lab.orchestration.gdp_deploy.S3BlobStore.from_boto3` -> `data_platform_pipelines.gdp_resilience.deploy.S3BlobStore.from_boto3`; `data_platform_lab.orchestration.gdp_deploy_cli.preview_sources` -> `data_platform_pipelines.gdp_resilience.deploy_cli.preview_sources`; `data_platform_lab.orchestration.gdp_deploy_cli.prepare_deployment` -> `data_platform_pipelines.gdp_resilience.deploy_cli.prepare_deployment`); adapted: the R2 bucket at lines 37 and 41 is the neutral `example-bucket` instead of the lab's real bucket name. Nothing else changed |
| `tests/test_gdp_postgres_live.py` | `python/tests/test_gdp_postgres_live.py` | copied; rewritten: the import statements at lines 17, 26, 125 (`data_platform_lab.serving.gdp_postgres` -> `data_platform_pipelines.gdp_resilience.postgres`; `data_platform_lab.serving.gdp_reader` -> `data_platform_pipelines.gdp_resilience.reader`; `data_platform_lab.serving.gdp_reader_api` -> `data_platform_pipelines.gdp_resilience.reader_api`); adapted: the reader scripts are found in `examples/` and the source inventory in `configs/`, both at `parents[1]`, because they and `tests/` are at the repository root here. Opt-in as in the lab (`DPL_GDP_POSTGRES_LIVE=1`), and run by `integration.yml` and `gdp-resilience-ingestion.yml`; its R client branch (`DPL_GDP_TEST_R=1`) needs the lab's `scripts/gdp_reader.R`, which is not copied, so no workflow enables it. Nothing else changed |
| `.github/workflows/gdp-resilience-ingestion.yml` | `.github/workflows/gdp-resilience-ingestion.yml` | adapted: the lab's `python/` directory is this repository's root, so the `cd python` and `working-directory: python` lines are gone and `--sources` reads `configs/gdp-resilience-sources.json`; the path filters name this repository's files (the `gdp_resilience` and `registry` packages, the dispatcher, the dataset service, the GDP tests, `examples/gdp_reader.py`, `pyproject.toml`, `poetry.lock` and the workflow) and drop the lab's storage, research and R-script paths; the console script is `data-platform-pipelines`, with the same commands; Poetry installs the `serving` and `postgresql` extras (psycopg is a base dependency of the lab); the R client install and `DPL_GDP_TEST_R` are dropped, since `scripts/gdp_reader.R` is not copied; and the last step runs `tests/test_gdp_deploy.py` only, without the second database and the `DPL_GDP_DEPLOY_*` settings that `test_gdp_deploy_live.py` and `test_research_catalog.py` need (P6-9). The triggers, `permissions: contents: read`, the PostgreSQL service, the pinned public registry checkouts, Python 3.12, the checks, the artifacts and the action versions are the lab's |
| `examples/gdp_reader.py` | `scripts/gdp_reader.py` | copied byte-for-byte |
| `examples/ons_pay_reader.py` | `scripts/ons_pay_reader.py` | copied byte-for-byte |
| `examples/research_data.R` | `scripts/research_data.R` | copied byte-for-byte; `research_data.R` keeps the lab's default executable `data-platform-lab`, whose `research-data` command moves with the research catalogue (P6-9) |
| `tests/test_lab_compatibility_gdp_serving.py` | - | new: the publication plan, the schema statements and digest, the SQL and COPY rows that publication, verification and schema initialisation issue (to a recording stand-in connection, no database), the reader's pages, refusals and JSON, the API's responses through FastAPI's test client, the deployment's plan, preparation and publication receipts with a local store and HTTPS blocked, and the reports and refusals of the three commands, compared with values frozen by running the same scenario code on the lab at the source commit. Its Gold input is built with `tests/test_lab_compatibility_gdp.py`'s scenario helpers |
| - | `python/tests/test_gdp_deploy_live.py` | not copied: it imports `data_platform_lab.research.cli`, which moves to `data-platform-lakehouse`, so it stays in the lab until P6-9 |
| `src/data_platform_pipelines/cli/main.py`, `tests/test_dependency_boundary.py`, `.github/workflows/ci.yml`, `.github/workflows/integration.yml`, `README.md`, `CHANGELOG.md` | - | new in P6-0; this pull request fills its sections: the `gdp-resilience-postgres`, `gdp-resilience-serve` and `gdp-resilience-deploy` commands; psycopg paired with `gdp_resilience.postgres`, `postgres_cli`, `reader` and `deploy`, DuckDB with `gdp_resilience.postgres` (which loads it to read Gold), FastAPI with `reader_api` and `reader_cli`, and uvicorn with `reader_cli`; the wheel check of the schema digest, the three commands' refusals and FastAPI's lazy loading; the PostgreSQL service and the steps that rebuild the GDP evidence and run `tests/test_gdp_postgres_live.py`; and the module and extra tables |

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
| `src/data_platform_pipelines/economic_dashboard/bundle.py` | `python/src/data_platform_lab/serving/economic_dashboard.py` | copied; rewritten: the import statements at lines 11-12 (`data_platform_lab.config.object_storage` -> `data_platform_connectors.object_storage.roles`; `data_platform_lab.storage.local` -> `data_platform_connectors.object_storage.local`); adapted: the dashboard repository that `inventory` required (a private repository's name, line 33) is the keyword-only `source_repository`, with no default, of `inventory`, `publish` and `retrieve` (which pass it on, also to the parent's inventory), and the required `--source-repository` of `main`; `inventory` refuses a value that is not `owner/name` (`REPOSITORY`) before anything else. Nothing else changed |
| `scripts/economic_dashboard_bundle.mjs` | `scripts/economic_dashboard_bundle.mjs` | adapted: the repository that the lab names at lines 33 and 83 (the parent's check and the manifest) is the script's second argument, before the commit, refused unless `owner/name`, and the header comment lists the arguments. Nothing else changed |
| `tests/test_economic_dashboard.py` | `python/tests/test_economic_dashboard.py` | copied; rewritten: the import statements at lines 8-9 (`data_platform_lab.serving.economic_dashboard` -> `data_platform_pipelines.economic_dashboard.bundle`; `data_platform_lab.storage.local` -> `data_platform_connectors.object_storage.local`); adapted: the manifests name the fictional `REPOSITORY` (`example-owner/example-dashboard`), which every `publish` and `retrieve` is given, instead of the lab's repository (lines 26, 62). Nothing else changed |
| `tests/test_lab_compatibility_dashboard.py` | - | new: archive keys and objects, read-backs and refusals of the bundle module, and the bundles, manifests and refusals of the script on a fictional dashboard checkout, compared with values frozen by running the same scenario code on the lab at the source commit with its repository replaced by the fictional one; the same scenarios on the unchanged lab and on these copies given the lab's repository gave identical results; and checks of the new parameter |
| `README.md`, `CHANGELOG.md`, `.github/workflows/ci.yml` | - | new in P6-0; this pull request fills its sections: the module and extra tables, and the wheel check that the parameter is required |

## P6-9 Research refresh

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-10 Composed CLI

| File here | Original path at the source commit | Treatment |
|---|---|---|

## P6-D Docs

| File here | Original path at the source commit | Treatment |
|---|---|---|
