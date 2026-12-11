# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

## [0.6.0] - 2026-12-11

### Changed

- Pin `data-platform-lakehouse` v0.5.0 at `cb2440187e3562dea4f16d768259884d35e8377c`, enabling
  the generic Silver recipe's `omit_rows_without` in research refresh jobs: rows with no value in
  the listed columns are left out before the quality gates. Core and connectors stay at v0.2.1.
- Synchronise the lockfile, package pin checks and installed-wheel smoke tests. No other
  dependency or deployment setting changes.

## [0.5.0] - 2026-12-10

### Changed

- Pin `data-platform-lakehouse` v0.4.0 at `e2b1b3cdceb9ce7f1ee166262569ff41329cbe2f`, enabling
  curation and archival of tables from its Weekly Oil Bulletin (`ec-oil-bulletin-prices`,
  `ec-oil-bulletin-rates`) and AMECO (`ameco-zip`) adapters. Core and connectors stay at v0.2.1.
- Synchronise the lockfile, package pin checks and installed-wheel smoke tests. No other
  dependency or deployment setting changes.

## [0.4.2] - 2026-12-10

### Changed

- Licence: the PolyForm Noncommercial License 1.0.0 replaces the MIT License (see
  [LICENSE](LICENSE)). The code is that of 0.4.1, which remains available under the MIT License.
- Pin `data-platform-core` v0.2.1 (`11ea047d36dc5c1bc38b3950cd68f2c1568b94e3`),
  `data-platform-connectors` v0.2.1 (`ceb498c094f7d2774f17a18a996bdffe5f55c9ce`) and `data-platform-lakehouse` v0.3.1
  (`e439c525d1b8a321114a0c059e672a52075465ed`): their earlier code under the same licence.

## [0.4.1] - 2026-12-08

### Fixed

- `scripts/registry_ingest_inputs.py` refuses a registry commit whose generated
  `datasets/catalog.json` does not list exactly its dataset folders, and names the missing
  ones, as the lab's script has since `b06d14e`. Before, such a commit (a pull request branch
  commit, or a merge before the registry's "Regenerate registry catalogues and reports")
  failed later, in curation, with a generic message.

## [0.4.0] - 2026-12-08

### Changed

- Pin `data-platform-lakehouse` v0.3.0 at `268caddba8e01b06124a5506d66053c356ec2871`,
  enabling curation and archival of flat XLSX-derived Silver tables. Core and connectors stay at v0.2.0.
- Synchronise the lockfile, package pin checks and installed-wheel smoke tests.
  No other dependency or deployment setting changes.

## [0.3.0] - 2026-12-08

The composed command line (P6-10): the commands of the lab's command line that
`data-platform-connectors` and `data-platform-lakehouse` already provide, run under the lab's
names with every argument unchanged, and with no deployment state: nothing here registers a
provider, sets a deployment's default or reads an environment file. No lab module moves, since
the lab runs the same commands through aliases of the same modules; the group was written
against `data-platform-lab` at `25de60c` (see [PROVENANCE.md](PROVENANCE.md)). The requirements
are those of 0.2.0, seven new extras declare the provider commands' drivers, and every module
still imports without extras. This version completes the groups listed in the README (P6-1 to
P6-10 and P6-D).

### Added

- Eleven commands under the lab's names, 36 in all: `config`, `gcp`, `bigquery`, `firestore`,
  `mongodb`, `motherduck` and `tidb`, which are connectors' commands, and `generic-curate`,
  `raw-data`, `raw-inventory` and `partitioned-data`, the lakehouse's. `research-data` and
  `research-refresh` arrived in 0.2.0.
- `cli.composed` (new): one function per command, which imports connectors' or the lakehouse's
  command when it runs and passes every argument on, and `install_lakehouse_services`, which
  each provider command calls first (below).
- Extras `mysql`, `tidb`, `motherduck`, `bigquery`, `firestore`, `gcp` and `parquet`: the
  drivers of connectors' extras of the same names (`tidb` is `mysql`), with connectors'
  constraints. No module here imports them.
- Tests: `tests/test_composed_cli.py` (lazy imports, the wiring and a caller's own services,
  failures without the wiring as connectors' own, unknown commands, `raw-data --contract` with
  and without a contract resolver, no registration, and each composed command against its own
  with no providers and with synthetic ones), and `tests/test_lab_compatibility_cli.py`, which
  compares every command's and operation's help, usage errors, exit statuses, refusals before
  any connection, and the provider commands' publication plans and local queries of a pinned
  table, with `motherduck query --parquet-out`, with values frozen from the lab's own code.
- CI: the wheel check of every composed command's help, of the wiring, of `raw-data
  --contract` without a resolver and of connectors' missing-driver messages, and wheel installs
  with the `tidb` and `gcp` extras.

### Changed

- `poetry.lock`: adds PyMySQL and the Google Cloud client libraries with their dependencies, and
  makes pyarrow an optional main dependency as well as a development one; DuckDB stays at 2.0.1
  and pyarrow at 26.0.1.

### Differs from data-platform-lab

- **The lakehouse's services are installed when a provider command runs.** A provider command
  installs the lakehouse's pinned-source resolver and verified Parquet export into connectors
  when it runs, where the lab's command line installs them when it is imported; a resolver or
  exporter that the caller installed first is kept. Importing the dispatcher, and running
  `config` or a lakehouse command, installs nothing and imports no driver.
- **No deployment state.** The lab's package root registers its providers, the TiDB default
  database, its research cache as the default `--cache-root` and its source contracts'
  resolver. None of it is here, so `config quota --provider` offers no provider,
  `TIDB_DATABASE` is required, the default cache is connectors' and `raw-data --contract` finds
  no resolver, until a composition root registers its own. `tests/test_lab_compatibility_cli.py`
  documents these outcomes, and a synthetic registration of the same kind restores the lab's.
- **`raw-data --contract` without a contract resolver** exits with status 1, as the lab's
  command does when resolution fails, and prints one line saying that a composition root must
  register a resolver, instead of the lakehouse's uncaught `RegistryError`; every other error
  propagates unchanged.
- **Eight commands stay in the lab**, as neither connectors nor the lakehouse provides them:
  `benchmark`, `broker`, `iceberg`, `metadata`, `recovery`, `storage`, `stream` and
  `warehouse`.

### Kept from data-platform-lab

- The command names, every argument, and the outcomes that the lab's registrations do not
  decide, frozen from the lab's own code in `tests/test_lab_compatibility_cli.py`.

## [0.2.0] - 2026-12-08

ONS pay serving and releases (P6-5b), alerting (P6-6), production promotion and the ONS
PostgreSQL workflow (P6-7), and the research refresh with the GDP and ONS archive definitions and
adapters (P6-9), copied from `data-platform-lab` at `41d96ff` without its Git history (see
[PROVENANCE.md](PROVENANCE.md)). It now requires `data-platform-lakehouse` 0.2.0 by Git tag,
without extras, which requires the same core and connectors tags as this package; the other
requirements and the extras are those of 0.1.0, and every module still imports without extras.
The composed command line (P6-10) is not in this version.

### Added

- Seven commands under the lab's names, 25 in all: `ons-pay-serve`, `ons-pay-compare`,
  `ons-pay-release`, `neon-production`, `ons-pay-postgres`, `research-data` and
  `research-refresh`, each with its group below.
- ONS pay serving and releases (P6-5b), copied from the lab at `41d96ff` by `tools/extract.py`
  (nothing in this group differs from `3c77d31`):
  - `ons_pay.postgres_catalog`, `ons_pay.api`, `ons_pay.serving_cli` (the lab's `serving.cli`),
    `ons_pay.compare` and `ons_pay.compare_cli` (`serving.ons_pay_compare*`) and
    `ons_pay.release_store`;
  - the `ons-pay-serve` and `ons-pay-compare` commands;
  - tests: the lab's serving, PostgreSQL serving, comparison and release tests (the release tests
    need POSIX file locks), the evidence test of the release pointer that 0.1.0 left out, and
    `tests/test_lab_compatibility_ons_serving.py`, which compares the PostgreSQL catalogue's
    statements and results, the API's routes, status codes, bodies and OpenAPI document,
    comparison reports, release events, pointers and refusals, and both commands' JSON and
    refusals with values frozen from the lab's own code;
  - CI: the wheel check of the two commands, of the serving app and of the API module's lazy
    FastAPI and pydantic imports.
- ONS pay alerting (P6-6), copied from the lab at `41d96ff` by `tools/extract.py`:
  - `ons_pay.monitoring.release_health`, `release_history`, `alert_policy`, `history_alerts`,
    `history_replay`, `alert_comparison` and `alert_comparison_gate` (the lab's
    `observability.ons_pay_*`), `ons_pay.release_cli` (`serving.release_cli`) and the three
    example configurations in `configs/`. Only `release_history` differs from `3c77d31`: it
    takes its tolerance for future timestamps from `ons_pay.curation`;
  - the `ons-pay-release` command;
  - tests: the lab's release health, history, alert policy, history alert, replay, policy
    comparison and comparison gate tests (they need POSIX file locks), the examples test of
    `tests/test_ons_pay_observability_export.py`, which 0.1.0 skipped, and
    `tests/test_lab_compatibility_ons_alerting.py`, which compares assessments, archived
    records, trends, policy and gate fingerprints, alerts, replays, comparisons, gate
    evaluations and the command's JSON, CSV, Prometheus text, exit codes and refusals with
    values frozen from the lab's own code;
  - CI: the wheel check of the command before a release exists, without extras too.
- Production promotion and the ONS PostgreSQL workflow (P6-7), copied from the lab at `41d96ff`
  by `tools/extract.py` (nothing in this group differs from `3c77d31`):
  - `promotion.neon` (the lab's `orchestration.neon_production`), the first module of the
    `promotion` package, and `ons_pay.postgres_cli` (`orchestration.ons_pay_postgres_cli`);
  - the `neon-production` and `ons-pay-postgres` commands;
  - tests: the lab's production promotion and ONS PostgreSQL workflow tests, its live workflow
    and PostgreSQL serving tests, behind `DPL_POSTGRES_SERVICE_LIVE`, and
    `tests/test_lab_compatibility_promotion.py`, which compares the plan, status, schema
    initialisation and GDP and ONS stage reports, the production writer's privilege checks, the
    statements, publication attempts and index rows of an ONS publication, and both commands'
    JSON, exit codes and refusals with values frozen from the lab's own code;
  - docs: `docs/neon-production-promotion.md`;
  - CI: the wheel check of the production plan and of both commands' refusals, without extras
    too; the integration workflow runs the two live tests against their own Compose PostgreSQL.
- Research refresh and archive adapters (P6-9), copied from the lab at `41d96ff` by
  `tools/extract.py` (nothing in this group differs from `3c77d31`, nor from the lab's main at
  `5282133`):
  - the `research_refresh` and `archive` packages: `research_refresh.refresh` and
    `research_refresh.cli` (the lab's `orchestration.research_refresh*`), `archive.adapters` and
    `archive.adapters_cli` (`research.adapters*`), `archive.definitions`
    (`research.definitions`, below) and `archive.cli` (new), the lakehouse's research-data
    command with `models`, `archive-gdp` and `archive-ons` registered, as the lab's package root
    registers them;
  - the `research-data` and `research-refresh` commands;
  - configuration: `configs/research-ingest/eu-engel-basic-needs.recipe.json` and
    `portugal-gdp-population-revision.recipe.json`, which registry ingestion jobs name by their
    path in this repository;
  - tests: the lab's refresh tests; the adapters' part of its research catalogue tests;
    `tests/test_gdp_deploy_live.py`, opt-in (`DPL_GDP_DEPLOY_TEST=1`), which 0.1.0 left in the
    lab; `tests/support/generic_archive.py`, the lab's generic Silver test batch;
    `tests/test_archive_definitions.py`, which builds the definitions as the lab does and checks
    that they equal the frozen ones; and `tests/test_lab_compatibility_research_refresh.py`,
    which compares refresh job identities and pins, refresh, verification and reuse reports, the
    archive's objects and catalogue, refusals, both commands' JSON, the model definitions, the
    adapters' manifests for an ONS vintage and a GDP deployment, and their Parquet checks with
    values frozen from the lab's own code;
  - CI: the wheel check of the lakehouse's definitions, of both commands' refusals and of
    DuckDB's lazy loading; `gdp-resilience-ingestion.yml` runs the lab's complete deployment step
    again (`test_gdp_deploy_live` and `test_research_catalog`, in a second disposable database),
    and `integration.yml` runs `test_gdp_deploy_live` against its PostgreSQL service.

### Changed

- New dependency: `data-platform-lakehouse` 0.2.0 by Git tag, without extras; the lock adds it
  at `5acef0c` and nothing else. It requires the core and connectors tags this package requires,
  and two tags of one package cannot be installed together, so `tests/test_package.py` checks
  that the pins agree. `tests/test_dependency_boundary.py` allows `data_platform_lakehouse`, and
  pydantic, which FastAPI brings with the `serving` extra.
- `tools/module_map.toml`: `[moves.P6-9]` also moves the lab's research definitions, adapters and
  adapters command here, which the map had sent to the lakehouse (68 modules in all);
  `[equivalents.P6-9]` rewrites imports of the eight lab modules that the lakehouse holds to its
  modules; and `[test_support.P6-9]` maps the lab's generic-archive test helper to
  `tests/support/`.
- Docs: the links of `docs/ons-pay-alert-comparison-gates.md` and
  `docs/ons-pay-history-alerting.md` to their example configurations point to `configs/` here,
  and `docs/gdp-resilience-deployment.md` links to the production promotion page here.

### Differs from data-platform-lab

- **Drivers are imported where they are used.** The P6-5b modules import psycopg, DuckDB,
  FastAPI and pydantic where they use them, so that every module imports without extras:
  `ons_pay.api` defines its query types, models and response helper in `create_app`, unchanged.
  Without DuckDB, `ons-pay-compare` fails when the comparison starts instead of naming the
  serving extra, as `ons-pay-publish-plan` does, and `ons-pay-release` no longer names the
  serving extra when it starts: the history reads and the validations run, and an action that
  queries fails when it starts.
- **The research archive and generic curation are the lakehouse's.** The P6-9 modules import the
  lab's research catalogue, generic archive, raw inventory and mirror, registry, research command
  and generic curation from `data-platform-lakehouse`, where every private helper they import has
  the same name.
- **The model definitions are the lakehouse's frozen v1 objects.** In `archive.definitions`,
  `DEFINITIONS` and `unit` are those of `data_platform_lakehouse.archive.models_v1`, which its
  research archive registers itself, instead of definitions built from the GDP and ONS modules,
  which the archive registry would refuse as a second unit resolver for the same dataset IDs.
  `ONS`, `columns`, `describe_models` and `register` are the lab's.
- **Article contracts stay in the lab.** `research-data` offers `models`, `archive-gdp` and
  `archive-ons`, not the lab's `resolve`; `tests/test_gdp_deploy_live.py` loads the archived
  table by its exact pins instead of resolving an article contract, without the R client; and
  the article contract test stays in the lab.
- **Test fixtures and pages are neutral.** The production promotion tests use a neutral database
  name, the refresh tests leave out the check of the private pilot job, and
  `docs/neon-production-promotion.md` leaves out the lab's record of one inspection of its
  databases. The research catalogue's own refusal tests went to the lakehouse.

### Kept from data-platform-lab

- The command names, and the production target labels `neon-prod-gdp` and `neon-prod-ons`.
- The two research-ingest recipes and the three alert example configurations, byte for byte.
- The behaviour of every module moved, frozen from the lab's own code in
  `tests/test_lab_compatibility_*.py`.

## [0.1.0] - 2026-12-07

First version: canonical registry ingestion, the GDP resilience data path from Bronze to Gold
with its PostgreSQL serving, reader and deployment, the economic dashboard bundle, ONS pay
curation, refresh, monitoring and publication, and the pipeline documents, copied from
`data-platform-lab` without its Git history: the registry, GDP resilience and economic dashboard
code at `3c77d31`, and the ONS pay code and the documents at `41d96ff`, which has the lab's ONS
audit-timing fixes (see [PROVENANCE.md](PROVENANCE.md)). Requires
`data-platform-core[manifest]` 0.2.0, `data-platform-connectors[s3,postgresql]` 0.2.0 (with
boto3 and psycopg) and DataExcept 1.2.0, by Git tag; the extras `analytics`, `serving`,
`postgresql`, `mongodb` and `s3` declare the drivers that the modules import themselves, and
every module imports without them. ONS pay serving and releases (P6-5b), alerting (P6-6),
promotion (P6-7), the research refresh (P6-9) and the composed command line (P6-10) are not in
this version.

### Added

- The `data_platform_pipelines` package with its subpackages (`registry`, `orchestration`,
  `serving`, `gdp_resilience`, `ons_pay`, `ons_pay.monitoring`, `promotion`,
  `economic_dashboard`, `cli`), each `__init__` a docstring only, and `py.typed`; `promotion`
  holds no module yet.
- `data-platform-pipelines`, a command dispatcher that imports a command's module only when the
  command runs, with the 18 commands below under the lab's names. An unknown command exits with
  status 2 and a message that lists the commands. The help prints the command list without
  wrapping, which split names at hyphens, and `tests/test_cli.py` compares it with whitespace
  collapsed.
- Dependencies: `data-platform-core[manifest]` 0.2.0 and
  `data-platform-connectors[s3,postgresql]` 0.2.0 by Git tag, and DataExcept 1.2.0; the extras
  `analytics`, `serving`, `postgresql`, `mongodb` and `s3` with the lab's version constraints;
  DuckDB locked at 2.0.1 and pyarrow (development only) at 26.0.1, as in the lab.
- `tests/test_dependency_boundary.py`: no import of `data_platform_lab`, `data_platform_ops` or
  `data_platform_access`, no relative import, each driver only in the modules listed for it and
  installed by an extra, and package `__init__` modules that import nothing. DuckDB, psycopg,
  FastAPI, uvicorn and PyMongo are each paired with the modules that import them, and the test's
  example refusals are checked against no pairs.
- `tools/extract.py` and `tools/module_map.toml`: copy lab modules, tests and files at an
  explicit commit, rewriting only import statements, `importlib` package and module strings and,
  in tests, patch targets; refuse any lab import that the map does not cover; print a normalised
  diff, a verdict and the PROVENANCE.md rows. The map's `[aliases]` table is generated from the
  lab (31 aliases of core and connectors modules), and its `[moves]`, `[files]` and
  `[test_support]` tables group 65 modules, 17 files and three lab test modules whose helpers
  moved to `tests/support/` by pull request, those of later versions included.
- CI on Python 3.11 to 3.14 (Linux, and Windows at both ends), with a short pytest `--basetemp`
  for Windows' path limit; wheel and sdist checks without extras and with each extra, which also
  check from the wheel the SQL and schema digests, every command below and which drivers each
  extra loads; a pinned gitleaks scan; and a manual integration workflow that runs the live
  tests against disposable PostgreSQL, MongoDB and Garage S3 services.
- Registry ingestion and foundations (P6-1), copied from the lab at `3c77d31` by
  `tools/extract.py`:
  - `registry.handoff`, `registry.fetch` and `registry.cli` (the lab's `ingestion.registry_*`),
    `orchestration.run_guard` (`orchestration.local_run_guard`), `serving.postgres_service` with
    its migration `sql/0001_curated_dataset_service.sql`, `serving.postgres_service_cli` and
    `scripts/registry_ingest_inputs.py`;
  - the `registry-ingest` and `postgres-service` commands;
  - tests: the lab's registry handoff, ingest-input and run-guard tests, a dataset-service smoke
    test, and `tests/test_lab_compatibility_registry.py`, which compares receipts, requests,
    migration digests and statements, guard files and ingest inputs with values frozen from the
    lab's own code.
- GDP resilience data path (P6-2), copied from the lab at `3c77d31` by `tools/extract.py`:
  - `gdp_resilience.bronze` (the lab's `ingestion.gdp_resilience_batch`),
    `gdp_resilience.decode` (`curation.gdp_silver_decode`), `gdp_resilience.silver` and
    `gdp_resilience.silver_cli` (`curation.gdp_silver*`), `gdp_resilience.gold` and
    `gdp_resilience.gold_cli` (`curation.gdp_gold*`) with the four SQL models
    `sql/gdp_gold_*.sql`, and `configs/gdp-resilience-sources.json`;
  - the `gdp-resilience-ingest`, `gdp-resilience-silver` and `gdp-resilience-gold` commands;
  - tests: the lab's GDP batch, Silver and Gold tests, and `tests/test_lab_compatibility_gdp.py`,
    which compares the source inventory, Bronze receipts and requests, decoded rows, Silver and
    Gold receipts, Parquet bytes, the Gold vintage identity and SQL digests, refusals and command
    reports with values frozen from the lab's own code.
- GDP resilience serving and deploy (P6-3), copied from the lab at `3c77d31` by
  `tools/extract.py`:
  - `gdp_resilience.postgres` and `gdp_resilience.postgres_cli` (the lab's
    `serving.gdp_postgres*`), `gdp_resilience.reader`, `gdp_resilience.reader_api` and
    `gdp_resilience.reader_cli` (`serving.gdp_reader*`), `gdp_resilience.deploy` and
    `gdp_resilience.deploy_cli` (`orchestration.gdp_deploy*`), and the reader scripts
    `examples/gdp_reader.py`, `examples/ons_pay_reader.py` and `examples/research_data.R` (the
    lab's `scripts/`);
  - the `gdp-resilience-postgres`, `gdp-resilience-serve` and `gdp-resilience-deploy` commands;
  - `.github/workflows/gdp-resilience-ingestion.yml`, the lab's offline Bronze, Silver, Gold,
    PostgreSQL and deployment checks against the pinned public registry commits, with this
    repository's paths, console script and extras, and the integration workflow's steps that
    rebuild that evidence and run `tests/test_gdp_postgres_live.py`;
  - tests: the lab's GDP PostgreSQL, reader and deploy tests, the opt-in live PostgreSQL test,
    and `tests/test_lab_compatibility_gdp_serving.py`, which compares the publication plan, the
    schema and the SQL that publication issues, the reader's pages and JSON, the API's responses,
    the deployment's plan and receipts, and the commands' reports and refusals with values frozen
    from the lab's own code.
- ONS pay refresh and monitoring (P6-4), copied from the lab at `41d96ff` by `tools/extract.py`:
  - `ons_pay.curation` (the lab's `curation.ons_pay`) with its SQL in `ons_pay/sql/`,
    `ons_pay.curation_cli`, `ons_pay.catalog` (`serving.catalog`), `ons_pay.refresh`,
    `ons_pay.refresh_job`, `ons_pay.job_preparation`, `ons_pay.refresh_cli`, `ons_pay.transform`
    and `ons_pay.transform_cli` (`orchestration.ons_pay_*`), and
    `ons_pay.monitoring.batch_audit`, `transform_audits`, `monitor`, `monitor_cli`, `job_status`,
    `job_status_cli`, `load_verification` and `load_verification_cli`
    (`observability.ons_pay_*`);
  - the `ons-pay-curate`, `ons-pay-refresh`, `ons-pay-transform`, `ons-pay-monitor`,
    `ons-pay-job-status` and `ons-pay-load-verify` commands;
  - tests: the lab's ONS curation, refresh, job, transformation, monitoring, load-verification,
    S3 and clock-step tests, and its registry fetch-retry and verified-reuse tests, with the
    helpers they share in `tests/support/`, and `tests/test_lab_compatibility_ons_refresh.py`,
    which compares job files, SQL and file digests, the curated layout and tables, audits,
    reports, metrics and command output with values frozen from the lab's own code.
- ONS pay publication (P6-5a), copied from the lab at `41d96ff` by `tools/extract.py` (nothing in
  this group differs from `3c77d31`):
  - `ons_pay.publish_plan`, `ons_pay.publish_plan_cli`, `ons_pay.publish_sinks`,
    `ons_pay.publish_reconcile`, `ons_pay.publish_gate`, `ons_pay.publish_evidence`,
    `ons_pay.publish_evidence_cli` and `ons_pay.publish_cli` (the lab's `serving.publish_*`), and
    `ons_pay.monitoring.publication_status` and `publication_status_cli`
    (`observability.ons_pay_publication_status*`);
  - the `ons-pay-publish`, `ons-pay-publish-plan`, `ons-pay-publication-history` and
    `ons-pay-publication-status` commands;
  - tests: the lab's publication plan, sink, reconciliation, gate, evidence, baseline, command,
    status and metrics tests, its Neon environment, service-table and dataset-service tests, its
    registry fetch test, and its live PostgreSQL, MongoDB and dataset-service tests, behind their
    opt-in variables, and `tests/test_lab_compatibility_ons_publication.py`, which compares plans
    and record identities, the SQL, rows and documents the sinks issue, reconciliation and gate
    reports, evidence bytes and identities, the archive, publication-status reports and metrics,
    and every command's JSON and refusals with values frozen from the lab's own code.
- Economic dashboard (P6-8), copied from the lab at `3c77d31` by `tools/extract.py`:
  - `economic_dashboard.bundle` (the lab's `serving.economic_dashboard`) and
    `scripts/economic_dashboard_bundle.mjs`;
  - tests: the lab's bundle test, with a fictional repository, and
    `tests/test_lab_compatibility_dashboard.py`, which compares archive keys and objects,
    read-backs, the script's bundles and manifests, and every refusal with values frozen from the
    lab's own code, and checks the dashboard repository parameter (below).
- Documentation (P6-D), copied from the lab at `41d96ff`: the pipeline documents in `docs/` (24
  ONS pay pages, six GDP resilience pages, four registry-ingestion pages, two economic-dashboard
  pages and the PostgreSQL dataset service page), the 31 research proposals behind the
  registry-ingestion recipes in `docs/proposals/` and the three ONS pay examples in
  `docs/examples/`. Each page names its lab path in a first line; bucket names, GitHub Actions run
  links and the SHA-256 values of real artifacts are neutralised; links to lab pages and files
  that are not here are pinned to `41d96ff`; and a page that runs a command this package has
  names it under its title. The README lists the documents under "Documentation".

### Changed

- `data-platform-connectors` is required at tag `v0.2.0` instead of `v0.1.0`, the tag that the
  lab's source commits require and that the pull requests above were written against, so that
  the lab (from its pull request #189), pipelines and the control plane name the same tag of
  each package. The connectors modules that pipelines imports (`object_storage` and
  `relational.postgresql`) are identical in both tags, every value that the
  `tests/test_lab_compatibility_*.py` files froze from the lab on connectors 0.1.0 still holds,
  and the lock changes only the connectors entry.

### Differs from data-platform-lab

- **Drivers are imported where they are used.** `gdp_resilience.reader_api` imports FastAPI
  when it builds the app and `gdp_resilience.reader_cli` before serving; `ons_pay.catalog`
  imports DuckDB where it queries, and `ons_pay.publish_plan` where it reads the Gold table. So
  every module imports without the `serving` or `analytics` extra. `ons_pay.publish_cli` names
  each driver it imports literally, so that the boundary test sees which one loads.
- **The dashboard repository is a parameter.** The repository that the lab names in the
  economic dashboard code is now a parameter with no default: `source_repository` of
  `inventory`, `publish` and `retrieve` and the required `--source-repository` of
  `economic_dashboard.bundle`, and the second argument of `scripts/economic_dashboard_bundle.mjs`.
  Both refuse a repository that is not `owner/name`.
- **Three docstrings name modules here**: the publisher's future module (P6-1), the
  transformation-audit reader's module (P6-4) and the Neon reader's module (P6-5a).
- **Test fixtures are neutral or shared.** The bucket name in the deploy tests is
  `example-bucket`, the bundle test's repository is fictional, and the registry fetch test
  imports the helpers it shares from `tests/support/`.
- **Some tests stay in the lab for now.** `tests/test_gdp_deploy_live.py` stays until P6-9 and
  the demo's clock-step test stays in the lab; the evidence test of the release pointer waits
  for P6-5b's release store.

### Kept from data-platform-lab

- The command names, and the registry repository that the GDP resilience batch accepts,
  `DiogoRibeiro7/data`.
- The version constraints of core, DataExcept and every extra, and the locked DuckDB 2.0.1 and
  pyarrow 26.0.1, so that manifests that record an engine version do not change when a pipeline
  moves here.
- The behaviour of every module moved: receipts, requests, digests, SQL, Parquet bytes,
  identities, reports, metrics, refusals and command output, frozen from the lab's own code in
  `tests/test_lab_compatibility_*.py`.
- The documents' command lines, which are the lab's (`data-platform-lab <command>`).
