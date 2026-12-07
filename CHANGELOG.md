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

### P6-3 GDP serving and deploy

### P6-4 ONS refresh and monitoring

- From `data-platform-lab` at `41d96ff` rather than `3c77d31`, so as to include the lab's ONS
  audit-timing fixes (#184, #185), copied by `tools/extract.py`: `ons_pay.curation` (the lab's
  `curation.ons_pay`) with its SQL in `ons_pay/sql/`, `ons_pay.curation_cli`, `ons_pay.catalog`
  (`serving.catalog`), `ons_pay.refresh`, `ons_pay.refresh_job`, `ons_pay.job_preparation`,
  `ons_pay.refresh_cli`, `ons_pay.transform` and `ons_pay.transform_cli`
  (`orchestration.ons_pay_*`), and `ons_pay.monitoring.batch_audit`, `transform_audits`,
  `monitor`, `monitor_cli`, `job_status`, `job_status_cli`, `load_verification` and
  `load_verification_cli` (`observability.ons_pay_*`). Only imports and the SQL's resource
  package changed, except that the catalogue imports DuckDB where it queries, so that it imports
  without the `analytics` extra, and one docstring names the transformation-audit reader's
  module here.
- The `ons-pay-curate`, `ons-pay-refresh`, `ons-pay-transform`, `ons-pay-monitor`,
  `ons-pay-job-status` and `ons-pay-load-verify` commands, with the lab's names. The
  dispatcher's help prints its command list without wrapping, which split names at hyphens.
- Tests: the lab's ONS curation, refresh, job, transformation, monitoring, load-verification,
  S3 and clock-step tests, and its registry fetch-retry and verified-reuse tests (the demo's
  clock-step test stays in the lab), with the helpers they share in `tests/support/`, and
  `tests/test_lab_compatibility_ons_refresh.py`, which compares job files, SQL and file
  digests, the curated layout and tables, audits, reports, metrics and command output with
  values frozen from the lab's own code.
- CI: the wheel check of the SQL digests and the six commands, a short pytest `--basetemp` for
  Windows' path limit, and a disposable Garage S3 service for the live ONS test in the
  integration workflow.

### P6-5a ONS publication

### P6-5b ONS serving and releases

### P6-6 ONS alerting

### P6-7 Promotion

### P6-8 Economic dashboard

### P6-9 Research refresh

### P6-10 Composed CLI

### P6-D Docs
