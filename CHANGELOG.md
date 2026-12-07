# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

Each extraction pull request records its changes under its own heading below, so that parallel
pull requests never edit the same lines.

### P6-0 Scaffold

- The `data_platform_pipelines` package with its planned subpackages (`registry`,
  `orchestration`, `serving`, `gdp_resilience`, `ons_pay`, `ons_pay.monitoring`, `promotion`,
  `economic_dashboard`, `cli`), each `__init__` a docstring only, and `py.typed`.
- `data-platform-pipelines`, a command dispatcher that imports a command's module only when the
  command runs. Its command table is empty; an unknown command exits with status 2 and a message
  that lists the commands.
- Dependencies: `data-platform-core[manifest]` 0.2.0 and
  `data-platform-connectors[s3,postgresql]` 0.1.0 by Git tag, and DataExcept 1.2.0; the extras `analytics`, `serving`, `postgresql`, `mongodb` and `s3`
  with the lab's version constraints; DuckDB locked at 2.0.1 and pyarrow (development only) at
  26.0.1, as in the lab.
- `tests/test_dependency_boundary.py`: no import of `data_platform_lab`, `data_platform_ops` or
  `data_platform_access`, no relative import, each driver only in the modules listed for it and
  installed by an extra, and package `__init__` modules that import nothing.
- `tools/extract.py` and `tools/module_map.toml`: copy lab modules, tests and files at an
  explicit commit, rewriting only import statements, `importlib` package and module strings and,
  in tests, patch targets; refuse any lab import that the map does not cover; print a normalised
  diff, a verdict and the PROVENANCE.md rows. The map's `[aliases]` table is generated from the
  lab (31 aliases of core and connectors modules), and its `[moves]` and `[files]` tables group
  65 modules and 15 files by pull request.
- CI on Python 3.11 to 3.14 (Linux, and Windows at both ends), wheel and sdist checks with and
  without each extra, a pinned gitleaks scan, and a manual integration workflow for the live
  tests.

### P6-1 Foundations

- From `data-platform-lab` at `3c77d31`, copied by `tools/extract.py`: `registry.handoff`,
  `registry.fetch` and `registry.cli` (the lab's `ingestion.registry_*`),
  `orchestration.run_guard` (`orchestration.local_run_guard`), `serving.postgres_service` with
  its migration `sql/0001_curated_dataset_service.sql`, `serving.postgres_service_cli` and
  `scripts/registry_ingest_inputs.py`. Only imports and the migrations' resource package
  changed, and one docstring now names the publisher's future module here.
- The `registry-ingest` and `postgres-service` commands, with the lab's names.
- Tests: the lab's registry handoff, ingest-input and run-guard tests, a dataset-service smoke
  test, and `tests/test_lab_compatibility_registry.py`, which compares receipts, requests,
  migration digests and statements, guard files and ingest inputs with values frozen from the
  lab's own code.
- The boundary test's example refusals are checked against no pairs, since this and later pull
  requests pair those modules with their drivers.

### P6-2 GDP data path

- From `data-platform-lab` at `3c77d31`, copied by `tools/extract.py`: `gdp_resilience.bronze`
  (the lab's `ingestion.gdp_resilience_batch`), `gdp_resilience.decode`
  (`curation.gdp_silver_decode`), `gdp_resilience.silver` and `gdp_resilience.silver_cli`
  (`curation.gdp_silver*`), `gdp_resilience.gold` and `gdp_resilience.gold_cli`
  (`curation.gdp_gold*`) with the four SQL models `sql/gdp_gold_*.sql`, and
  `configs/gdp-resilience-sources.json`. Only imports and the SQL models' resource package
  changed; the registry repository the batch accepts stays `DiogoRibeiro7/data`.
- The `gdp-resilience-ingest`, `gdp-resilience-silver` and `gdp-resilience-gold` commands, with
  the lab's names.
- Tests: the lab's GDP batch, Silver and Gold tests, and `tests/test_lab_compatibility_gdp.py`,
  which compares the source inventory, Bronze receipts and requests, decoded rows, Silver and Gold
  receipts, Parquet bytes, the Gold vintage identity and SQL digests, refusals and command reports
  with values frozen from the lab's own code.
- DuckDB is paired with `gdp_resilience.silver` in the boundary test, and `tests/test_cli.py`
  compares the help epilog with whitespace collapsed, since argparse now wraps it.

### P6-3 GDP serving and deploy

- From `data-platform-lab` at `3c77d31`, copied by `tools/extract.py`: `gdp_resilience.postgres`
  and `gdp_resilience.postgres_cli` (the lab's `serving.gdp_postgres*`), `gdp_resilience.reader`,
  `gdp_resilience.reader_api` and `gdp_resilience.reader_cli` (`serving.gdp_reader*`),
  `gdp_resilience.deploy` and `gdp_resilience.deploy_cli` (`orchestration.gdp_deploy*`), and the
  reader scripts `examples/gdp_reader.py`, `examples/ons_pay_reader.py` and
  `examples/research_data.R` (the lab's `scripts/`). Only imports changed, except that
  `reader_api` imports FastAPI when it builds the app and `reader_cli` imports it before
  serving, so that both modules import without the `serving` extra.
- The `gdp-resilience-postgres`, `gdp-resilience-serve` and `gdp-resilience-deploy` commands,
  with the lab's names.
- `.github/workflows/gdp-resilience-ingestion.yml`, the lab's offline Bronze, Silver, Gold,
  PostgreSQL and deployment checks against the pinned public registry commits, with this
  repository's paths, console script and extras. `integration.yml` gains its PostgreSQL service
  and the steps that rebuild that evidence and run `tests/test_gdp_postgres_live.py`.
- Tests: the lab's GDP PostgreSQL, reader and deploy tests, the opt-in live PostgreSQL test, and
  `tests/test_lab_compatibility_gdp_serving.py`, which compares the publication plan, the schema
  and the SQL that publication issues, the reader's pages and JSON, the API's responses, the
  deployment's plan and receipts, and the commands' reports and refusals with values frozen from
  the lab's own code. `tests/test_gdp_deploy_live.py` stays in the lab until P6-9.
- psycopg, DuckDB, FastAPI and uvicorn are paired with the modules that import them in the
  boundary test, and the bucket name in the deploy tests is `example-bucket`.

### P6-4 ONS refresh and monitoring

### P6-5a ONS publication

### P6-5b ONS serving and releases

### P6-6 ONS alerting

### P6-7 Promotion

### P6-8 Economic dashboard

- From `data-platform-lab` at `3c77d31`, copied by `tools/extract.py`:
  `economic_dashboard.bundle` (the lab's `serving.economic_dashboard`) and
  `scripts/economic_dashboard_bundle.mjs`. Besides the imports, the dashboard repository that
  the lab names in the code is now a parameter with no default: `source_repository` of
  `inventory`, `publish` and `retrieve` and the required `--source-repository`, and the
  script's second argument. Both refuse a repository that is not `owner/name`.
- Tests: the lab's bundle test, with a fictional repository, and
  `tests/test_lab_compatibility_dashboard.py`, which compares archive keys and objects,
  read-backs, the script's bundles and manifests, and every refusal with values frozen from the
  lab's own code, and checks the new parameter.

### P6-9 Research refresh

### P6-10 Composed CLI

### P6-D Docs
