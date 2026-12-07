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

- From `data-platform-lab` at `41d96ff`, as P6-4 (nothing here differs from `3c77d31`), copied by
  `tools/extract.py`: `ons_pay.publish_plan`, `ons_pay.publish_plan_cli`,
  `ons_pay.publish_sinks`, `ons_pay.publish_reconcile`, `ons_pay.publish_gate`,
  `ons_pay.publish_evidence`, `ons_pay.publish_evidence_cli` and `ons_pay.publish_cli` (the
  lab's `serving.publish_*`), and `ons_pay.monitoring.publication_status` and
  `publication_status_cli` (`observability.ons_pay_publication_status*`). Only imports changed,
  except that the planner imports DuckDB where it reads the Gold table, so that it imports
  without the `analytics` extra, the publish command names each driver it imports literally,
  so that the boundary test sees which one loads, and one docstring names the Neon reader's
  module here.
- The `ons-pay-publish`, `ons-pay-publish-plan`, `ons-pay-publication-history` and
  `ons-pay-publication-status` commands, with the lab's names.
- Tests: the lab's publication plan, sink, reconciliation, gate, evidence, baseline, command,
  status and metrics tests, its Neon environment, service-table and dataset-service tests, its
  registry fetch test, which now imports the helpers it shares from `tests/support/`, and its
  live PostgreSQL, MongoDB and dataset-service tests, behind their opt-in variables (the
  evidence test of the release pointer waits for P6-5b's release store), and
  `tests/test_lab_compatibility_ons_publication.py`, which compares plans and record
  identities, the SQL, rows and documents the sinks issue, reconciliation and gate reports,
  evidence bytes and identities, the archive, publication-status reports and metrics, and
  every command's JSON and refusals with values frozen from the lab's own code.
- CI: the wheel check of the four commands and of the MongoDB driver's extra; the integration
  workflow starts its PostgreSQL and MongoDB services and runs the three live tests.

### P6-5b ONS serving and releases

- From `data-platform-lab` at `41d96ff`, as P6-4 and P6-5a (nothing here differs from
  `3c77d31`), copied by `tools/extract.py`: `ons_pay.postgres_catalog`, `ons_pay.api`,
  `ons_pay.serving_cli` (the lab's `serving.cli`), `ons_pay.compare` and `ons_pay.compare_cli`
  (`serving.ons_pay_compare*`) and `ons_pay.release_store`. Only imports changed, except that
  psycopg, DuckDB, FastAPI and pydantic are imported where they are used, so that every module
  imports without extras: the API module defines its query types, models and response helper in
  `create_app`, unchanged. Without DuckDB, `ons-pay-compare` now fails when the comparison
  starts instead of naming the serving extra, as `ons-pay-publish-plan` does.
- The `ons-pay-serve` and `ons-pay-compare` commands, with the lab's names.
- Tests: the lab's serving, PostgreSQL serving, comparison and release tests (the release tests
  need POSIX file locks, and its two command tests wait for P6-6's `ons-pay-release`), the
  evidence test of the release pointer that P6-5a left, and
  `tests/test_lab_compatibility_ons_serving.py`, which compares the PostgreSQL catalogue's
  statements and results, the API's routes, status codes, bodies and OpenAPI document, comparison
  reports, release events, pointers and refusals, and both commands' JSON and refusals with
  values frozen from the lab's own code.
- CI: the wheel check of the two commands, of the serving app and of the API module's lazy
  FastAPI and pydantic imports.

### P6-6 ONS alerting

- From `data-platform-lab` at `41d96ff`, as P6-4, P6-5a and P6-5b, copied by `tools/extract.py`:
  `ons_pay.monitoring.release_health`, `release_history`, `alert_policy`, `history_alerts`,
  `history_replay`, `alert_comparison` and `alert_comparison_gate` (the lab's
  `observability.ons_pay_*`), `ons_pay.release_cli` (`serving.release_cli`) and the three example
  configurations in `configs/`. Only imports changed. Only `release_history` differs from
  `3c77d31`: it takes its tolerance for future timestamps from `ons_pay.curation`. Without
  DuckDB, `ons-pay-release` no longer names the serving extra when it starts: the history reads
  and the validations run, and an action that queries fails when it starts.
- The `ons-pay-release` command, with the lab's name.
- Tests: the lab's release health, history, alert policy, history alert, replay, policy
  comparison and comparison gate tests (they need POSIX file locks); the two command tests of
  `tests/test_ons_pay_release.py` and the examples test of
  `tests/test_ons_pay_observability_export.py`, no longer skipped; and
  `tests/test_lab_compatibility_ons_alerting.py`, which compares assessments, archived records,
  trends, policy and gate fingerprints, alerts, replays, comparisons, gate evaluations and the
  command's JSON, CSV, Prometheus text, exit codes and refusals with values frozen from the lab's
  own code.
- Docs: the links of `docs/ons-pay-alert-comparison-gates.md` and
  `docs/ons-pay-history-alerting.md` to their example configurations point to `configs/` here.
- CI: the wheel check of the command before a release exists, without extras too.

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

- From `data-platform-lab` at `41d96ff`: the pipeline documents in `docs/` (24 ONS pay pages,
  six GDP resilience pages, four registry-ingestion pages, two economic-dashboard pages and the
  PostgreSQL dataset service page), the 31 research proposals behind the registry-ingestion
  recipes in `docs/proposals/` and the three ONS pay examples in `docs/examples/`. Each page
  names its lab path in a first line; bucket names, GitHub Actions run links and the SHA-256
  values of real artifacts are neutralised; links to lab pages and files that are not here are
  pinned to `41d96ff`; and a page that runs a command this package has names it under its title.
  The README lists the documents under "Documentation".
