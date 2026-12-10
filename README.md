# data-platform-pipelines

Pipeline definitions for the data platform: canonical registry handoffs, the GDP resilience data
path from bronze to PostgreSQL serving, ONS pay curation, refresh, monitoring, publication,
releases and alerting, promotion to production databases, and the economic dashboard bundle.
They are built on [`data-platform-core`](https://github.com/DiogoRibeiro7/data-platform-core)
and [`data-platform-connectors`](https://github.com/DiogoRibeiro7/data-platform-connectors), and
the research refresh and archive adapters on
[`data-platform-lakehouse`](https://github.com/DiogoRibeiro7/data-platform-lakehouse).
Scheduling, credentials and production configuration live elsewhere.

The code is being extracted from
[`data-platform-lab`](https://github.com/DiogoRibeiro7/data-platform-lab) without its Git history,
one pull request per group of modules, each copied by [`tools/extract.py`](tools/extract.py)
(below); [PROVENANCE.md](PROVENANCE.md) lists the source commit, the original path of every file
and what changed. Its design and the migration it belongs to are described in the
[data-platform-lab architecture records](https://github.com/DiogoRibeiro7/data-platform-lab/tree/main/docs/architecture).

Status: version 0.4.2 holds registry ingestion and the foundations, the GDP resilience data path
with its serving and deployment, ONS pay curation, refresh, monitoring, publication, serving,
releases and alerting, promotion to production databases, the economic dashboard bundle, the
research refresh and archive adapters, the composed command line and the documents (P6-1 to
P6-10 and P6-D; see [CHANGELOG.md](CHANGELOG.md)): every group listed under
[Modules](#modules).

## Import direction

| Package | May import |
|---|---|
| `data-platform-core` | the Python standard library only |
| `data-platform-connectors` | core and DataExcept; each driver only in its own modules, as an optional extra |
| `data-platform-pipelines` (this) | core, connectors, lakehouse (since P6-9) and DataExcept; each driver only in the modules that need it, as an extra of this package |

Pipelines never import the lab (`data_platform_lab`), the private control plane
(`data_platform_ops`) or the access SDK (`data_platform_access`). `data-platform-lakehouse`
joined the allowed packages with P6-9, the first pull request that needs it; its tag requires
the same core and connectors tags as this package (`tests/test_package.py` checks that the
pins agree). Package `__init__` modules hold a docstring only, so importing a
package never loads a driver, and every import is absolute, so that the lab's compatibility
shims can alias the modules here.
[`tests/test_dependency_boundary.py`](tests/test_dependency_boundary.py) parses every module and
fails on any import outside these rules, including imports inside functions, under
`TYPE_CHECKING` and through `importlib`. The package holds no deployment data: no account,
project, bucket or host names.

## Modules

Modules move one for one, so that each lab module can become a `sys.modules` alias of its copy
here. Bold rows group them by the pull request that moved them, or for P6-10, which moves no
module, that composed its commands. Version 0.4.2 holds every group.

| Module | Contents |
|---|---|
| `data_platform_pipelines.cli.main` | `data-platform-pipelines`, the command dispatcher ([below](#command-line)) |
| **P6-1 Foundations** | registry handoffs, the local run guard, the PostgreSQL dataset service |
| `data_platform_pipelines.registry.handoff` | verify a SHA-pinned canonical registry handoff against an exact registry checkout, load its objects into a `BlobStore` and write a receipt |
| `data_platform_pipelines.registry.fetch` | the same handoff fetched over HTTPS from its pinned URLs, with byte budgets, bounded retries and optional reuse of verified stored objects |
| `data_platform_pipelines.registry.cli` | `registry-ingest` |
| `data_platform_pipelines.orchestration.run_guard` | non-blocking, process-scoped guards for local writers |
| `data_platform_pipelines.serving.postgres_service` | transactional migrations and read-only readiness of the curated PostgreSQL schema; the SQL is `serving/sql/0001_curated_dataset_service.sql` |
| `data_platform_pipelines.serving.postgres_service_cli` | `postgres-service` |
| `scripts/registry_ingest_inputs.py` | prepare a registry ingestion job's expected mirror inventory and verified raw cache from a clean registry checkout |
| **P6-2 GDP data path** | GDP resilience bronze, silver and gold |
| `data_platform_pipelines.gdp_resilience.bronze` | check the four GDP resilience registry snapshots against the independent pins of `configs/gdp-resilience-sources.json`, load them through the registry fetch and replay them from verified storage; `gdp-resilience-ingest` |
| `data_platform_pipelines.gdp_resilience.decode` | decode the World Bank pages and Eurostat JSON-stat cubes into Silver rows that keep observed values, explicit nulls and absent cells apart |
| `data_platform_pipelines.gdp_resilience.silver` | bind every Bronze receipt to the pinned handoffs, recheck the stored bytes and write six immutable typed Parquet tables with a receipt |
| `data_platform_pipelines.gdp_resilience.silver_cli` | `gdp-resilience-silver` |
| `data_platform_pipelines.gdp_resilience.gold` | derive the input vintage's identity from a Silver receipt, run the four SQL models (`gdp_resilience/sql/gdp_gold_*.sql`) and write the Gold tables with a receipt of every digest |
| `data_platform_pipelines.gdp_resilience.gold_cli` | `gdp-resilience-gold` |
| `configs/gdp-resilience-sources.json` | the reviewed source inventory: each snapshot's registry commit and every object's path, SHA-256 and size |
| **P6-3 GDP serving and deploy** | GDP resilience PostgreSQL serving, reader and deploy |
| `data_platform_pipelines.gdp_resilience.postgres` | bind a Gold receipt to the source pins and its exact Silver receipt, verify every Gold file, type and row before connecting, and publish the vintage's four tables into the versioned `dpl_gdp_v1` schema in one transaction, or verify them without changing an accepted vintage; the schema and its grants have a fixed digest |
| `data_platform_pipelines.gdp_resilience.postgres_cli` | `gdp-resilience-postgres`: a local preview, and `init-schema`, `apply` and `verify` on an explicit `local-*` or `neon-dev-*` target, each with its own admin, writer or reader DSN |
| `data_platform_pipelines.gdp_resilience.reader` | read one explicitly selected, locally verified Gold vintage through a read-only PostgreSQL snapshot, reconciling the whole selected table before each page |
| `data_platform_pipelines.gdp_resilience.reader_api` | the loopback research API over that reader, which `create_app` builds with FastAPI |
| `data_platform_pipelines.gdp_resilience.reader_cli` | `gdp-resilience-serve`: serve one exact vintage on 127.0.0.1 with the dedicated reader DSN |
| `data_platform_pipelines.gdp_resilience.deploy` | the operator-controlled deployment: a metadata-only plan; local preparation of Bronze (in a local store or a reviewed private R2 bucket), Silver and Gold, with a receipt; then schema initialisation, publication and independent read-back on a reviewed database target |
| `data_platform_pipelines.gdp_resilience.deploy_cli` | `gdp-resilience-deploy`, one approved stage at a time: `plan`, `prepare`, `preview`, `init-schema`, `publish`, `verify` |
| `examples/gdp_reader.py`, `examples/ons_pay_reader.py`, `examples/research_data.R` | the lab's standalone reader clients (Python standard library, and R), which the live tests run against the loopback APIs and the research data command |
| **P6-4 ONS refresh and monitoring** | ONS pay curation, catalogue, refresh, transform and their monitoring |
| `data_platform_pipelines.ons_pay.curation` | model one verified ONS pay snapshot, from its registry ingestion receipt, as audited, immutable Silver and Gold Parquet; the SQL is `ons_pay/sql/` |
| `data_platform_pipelines.ons_pay.curation_cli` | `ons-pay-curate` |
| `data_platform_pipelines.ons_pay.catalog` | discover vetted curation receipts and query the fixed curated Parquet tables, read-only |
| `data_platform_pipelines.ons_pay.refresh` | verify, ingest, curate and audit pinned ONS pay snapshots from checkouts or over HTTPS, or stop after a load-only raw load |
| `data_platform_pipelines.ons_pay.refresh_job` | read a saved refresh job, identified by the SHA-256 of its bytes |
| `data_platform_pipelines.ons_pay.job_preparation` | prepare and save refresh jobs |
| `data_platform_pipelines.ons_pay.refresh_cli` | `ons-pay-refresh` |
| `data_platform_pipelines.ons_pay.transform` | curate a completed raw-load batch, with its own audit |
| `data_platform_pipelines.ons_pay.transform_cli` | `ons-pay-transform` |
| `data_platform_pipelines.ons_pay.monitoring.batch_audit` | the completed-run records that the refresh and transformation monitors share |
| `data_platform_pipelines.ons_pay.monitoring.transform_audits` | verify transformation audits and the evidence they link |
| `data_platform_pipelines.ons_pay.monitoring.monitor` | integrity, freshness and audit checks of a pinned vintage, as JSON or Prometheus metrics |
| `data_platform_pipelines.ons_pay.monitoring.monitor_cli` | `ons-pay-monitor` |
| `data_platform_pipelines.ons_pay.monitoring.job_status` | the status and success age of a saved job, from its audits |
| `data_platform_pipelines.ons_pay.monitoring.job_status_cli` | `ons-pay-job-status` |
| `data_platform_pipelines.ons_pay.monitoring.load_verification` | check stored raw loads, local or S3, without downloading or writing |
| `data_platform_pipelines.ons_pay.monitoring.load_verification_cli` | `ons-pay-load-verify` |
| **P6-5a ONS publication** | ONS pay publication plans, sinks, reconciliation, gate and evidence |
| `data_platform_pipelines.ons_pay.publish_plan` | prepare a deterministic, read-only relational or document publication plan of one pinned ONS pay Gold table, identified by the SHA-256 of its records |
| `data_platform_pipelines.ons_pay.publish_plan_cli` | `ons-pay-publish-plan` |
| `data_platform_pipelines.ons_pay.publish_sinks` | publish a validated plan through an injected PostgreSQL connection (idempotent upserts in one transaction) or MongoDB collection (replacements by stable ID); the Gold tables' definitions for the dataset service |
| `data_platform_pipelines.ons_pay.publish_reconcile` | read a published vintage back, read-only, and compare it with its plan |
| `data_platform_pipelines.ons_pay.publish_gate` | accept a publication only when the plan, the write receipt and the read-back agree |
| `data_platform_pipelines.ons_pay.publish_evidence` | immutable, content-addressed publication records in an append-only local archive |
| `data_platform_pipelines.ons_pay.publish_evidence_cli` | `ons-pay-publication-history` |
| `data_platform_pipelines.ons_pay.publish_cli` | `ons-pay-publish`: preview, publish or verify one pinned vintage, with optional recorded evidence and accepted baselines |
| `data_platform_pipelines.ons_pay.monitoring.publication_status` | the outcome and freshness of the latest archived attempt for one target, as JSON or Prometheus metrics |
| `data_platform_pipelines.ons_pay.monitoring.publication_status_cli` | `ons-pay-publication-status` |
| `infra/postgres-datasets-test/compose.yaml`, `sql/platform/001_pipeline_runs.sql` | the disposable PostgreSQL instance that the dataset service's live test starts, owns and restarts, and the run-metadata table that test creates there |
| **P6-5b ONS serving and releases** | ONS pay PostgreSQL catalogue, API, comparison and release store |
| `data_platform_pipelines.ons_pay.postgres_catalog` | serve only accepted publications from PostgreSQL: each vintage's rows are matched to accepted evidence in the local archive and read in bounded, read-only snapshots by a least-privilege reader |
| `data_platform_pipelines.ons_pay.api` | `create_app`: the read-only HTTP API over pinned vintages, from Parquet or from accepted PostgreSQL publications, and the manually activated release |
| `data_platform_pipelines.ons_pay.serving_cli` | `ons-pay-serve`: serve the API, on loopback unless told otherwise, and with PostgreSQL only through a dedicated reader setting |
| `data_platform_pipelines.ons_pay.compare` | compare two pinned Silver vintages, null-safe, and check the release gates' limits |
| `data_platform_pipelines.ons_pay.compare_cli` | `ons-pay-compare` |
| `data_platform_pipelines.ons_pay.release_store` | content-addressed, operator-controlled release events and the active pointer they lead to, which P6-6's `ons-pay-release` command manages |
| **P6-6 ONS alerting** | ONS pay release health, history and alert policies |
| `data_platform_pipelines.ons_pay.monitoring.release_health` | read-only health of the active release: the release chain, the monitor checks of its pinned vintage and conservative rollback advice, as JSON or Prometheus metrics |
| `data_platform_pipelines.ons_pay.monitoring.release_history` | opt-in, append-only history of those assessments as canonical, content-addressed records, verified against the release chain, and the trends read back from it |
| `data_platform_pipelines.ons_pay.monitoring.alert_policy` | versioned, immutable alert policies, with explicit overrides, fingerprinted by the SHA-256 of the effective policy |
| `data_platform_pipelines.ons_pay.monitoring.history_alerts` | read-only alert policies over the verified history; unavailable evidence never passes |
| `data_platform_pipelines.ons_pay.monitoring.history_replay` | replay of a policy at each archived assessment, from the verified prefix up to it only |
| `data_platform_pipelines.ons_pay.monitoring.alert_comparison` | paired comparison of two policies on one verified history |
| `data_platform_pipelines.ons_pay.monitoring.alert_comparison_gate` | versioned review budgets for such a comparison, and their evaluation |
| `data_platform_pipelines.ons_pay.release_cli` | `ons-pay-release`: `status`, `activate` and `rollback` (previews unless `--apply`), `assess` (`--record` archives it), `trends`, `alerts`, `replay-alerts`, `compare-alert-policies`, `validate-alert-policy` and `validate-alert-comparison-gate` |
| `configs/ons-pay-alert-policy.example.json`, `configs/ons-pay-alert-policy.candidate.example.json`, `configs/ons-pay-alert-comparison-gate.example.json` | the example policies and comparison gate that the pages in `docs/` use |
| **P6-7 Promotion** | promotion to the production PostgreSQL database |
| `data_platform_pipelines.promotion.neon` | `neon-production`: promote verified local GDP and ONS Gold vintages to a reviewed production PostgreSQL database, one explicit stage at a time (`plan`, `status`, `init-schema`, then `preview`, `publish` and `verify` for each family), with a dedicated admin, writer and reader setting for the reviewed host; writes name the host twice, and an ONS publication derives each table's attempt from one operator-chosen UUID |
| `data_platform_pipelines.ons_pay.postgres_cli` | `ons-pay-postgres`: preview one pinned ONS vintage, or with `--apply` ingest, curate and publish both Gold tables to the PostgreSQL dataset service, reconcile them and index the accepted publications |
| **P6-8 Economic dashboard** | the economic dashboard bundle |
| `data_platform_pipelines.economic_dashboard.bundle` | validate an economic snapshot bundle against its manifest's SHA-256 pin and the dashboard repository it must come from (`source_repository`, `--source-repository`: required, no default), publish it immutably under `economic-dashboard/v1/<pin>/` with the manifest last, and read it back |
| `scripts/economic_dashboard_bundle.mjs` | build that bundle with Node.js from a clean checkout of the dashboard repository at a pinned commit, offline or as a verified child of a parent bundle; its second argument is the repository's `owner/name`, which the manifest records |
| **P6-9 Research refresh** | the central research refresh, and the GDP and ONS models in the lakehouse's research archive |
| `data_platform_pipelines.research_refresh.refresh` | read a reviewed refresh job, identified by the SHA-256 of its bytes, that pins a registry inventory, catalogue and generic Silver recipe; curate the pinned raw files with the lakehouse's generic curation, publish them to the research archive, read everything back and only then accept the catalogue identity under the job's key; a replay verifies the archive instead of curating again |
| `data_platform_pipelines.research_refresh.cli` | `research-refresh`: `plan` (no storage), `apply` and `verify`, with archive and raw-mirror credentials kept apart |
| `data_platform_pipelines.archive.definitions` | the GDP and ONS model definitions and column units, which are the lakehouse's frozen v1 objects (`data_platform_lakehouse.archive.models_v1`), and `describe_models` |
| `data_platform_pipelines.archive.adapters` | adapt a prepared GDP deployment or a curated ONS vintage into an archive manifest, rechecking each Parquet file's checksum, schema, grain, values and coverage |
| `data_platform_pipelines.archive.adapters_cli` | the `models`, `archive-gdp` and `archive-ons` operations, registered into the lakehouse's research-data command |
| `data_platform_pipelines.archive.cli` | `research-data`: the lakehouse's research-data command with those three operations; the lab's `resolve`, for article contracts, is not here |
| `configs/research-ingest/*.recipe.json` | reviewed generic Silver recipes, which registry ingestion jobs name by their path in this repository |
| **P6-10 Composed CLI** | the provider commands, and the lakehouse's, under the lab's names |
| `data_platform_pipelines.cli.composed` | `config`, `gcp`, `bigquery`, `firestore`, `mongodb`, `motherduck` and `tidb` (data-platform-connectors' commands) and `generic-curate`, `raw-data`, `raw-inventory` and `partitioned-data` (data-platform-lakehouse's): each imports its command when it runs and passes every argument on; a provider command first installs the lakehouse's pinned-source resolver and verified Parquet export into connectors, keeping any that the caller installed first ([Composed commands](#composed-commands)) |

## Extras

| Extra | Installs |
|---|---|
| (none) | `data-platform-core[manifest]` 0.2.0, `data-platform-connectors[s3,postgresql]` 0.2.0, `data-platform-lakehouse` 0.3.0 and DataExcept 1.2.0, and with connectors' extras `boto3` and `psycopg[binary]` |
| `analytics` | `duckdb` >=2.0.1,<3.0 |
| `serving` | `duckdb`, `fastapi` and `uvicorn` |
| `postgresql` | `psycopg[binary]` 3.x |
| `mongodb` | `pymongo` 4.x |
| `s3` | `boto3` 1.x |
| `mysql`, `tidb` | `pymysql` 1.x |
| `motherduck` | `duckdb` and `pyarrow` |
| `bigquery` | `google-auth`, `google-cloud-bigquery` and `pyarrow` |
| `firestore` | `google-auth` and `google-cloud-firestore` |
| `gcp` | `google-auth`, `google-cloud-bigquery`, `google-cloud-firestore` and `pyarrow` |
| `parquet` | `pyarrow` >=17.0.0 |

Every version constraint is the lab's: `analytics`, `serving` and `mongodb` are the lab's own
extras, and `postgresql` and `s3` hold the lab's required psycopg and boto3 under connectors'
extra names. Because connectors' `s3` and `postgresql` extras are requirements of this package,
as they are of the lab, boto3 and psycopg are always installed and these two extras add nothing
yet; they declare the driver for the modules here that import it themselves, since the boundary
test accepts a driver only if an extra of this package installs it. DuckDB 2.0.0 is excluded
because MotherDuck rejects it. `poetry.lock` pins DuckDB 2.0.1 and pyarrow 26.0.1 (in the
development group, and from P6-10 in the extras that install it), the versions the lab locks:
manifests that record an engine version must not change when a pipeline moves here. No module
imports pyarrow.

The extras from `mysql` to `parquet` (P6-10) are those of connectors' provider commands:
each installs what connectors' extra of the same name installs, with connectors' constraints
(`tests/test_package.py`), and `tidb` is `mysql` under the name that connectors' TiDB command
gives when PyMySQL is missing. Poetry cannot add extras to a required dependency, so each extra
names the drivers itself. No module here imports them; the provider commands import them when
they connect, and when a driver is missing they say which extra installs it.

Every module imports without extras: no driver is loaded at import time (`tests/test_package.py`,
and CI from the wheel). The modules that need an extra to run, by pull request:

| Module | Extra |
|---|---|
| **P6-1 Foundations** | |
| `serving.postgres_service`, `serving.postgres_service_cli` (`--apply`, `--verify`) | `postgresql` |
| `registry.cli` (`--backend s3`) | `s3`, through connectors' `S3BlobStore` |
| **P6-2 GDP data path** | |
| `gdp_resilience.silver`, `gdp_resilience.gold`, `gdp_resilience.silver_cli` and `gdp_resilience.gold_cli` (`--apply`) | `analytics` |
| `gdp_resilience.bronze`, `gdp_resilience.silver_cli` (`--backend s3`) | `s3`, through connectors' `S3BlobStore` |
| **P6-3 GDP serving and deploy** | |
| `gdp_resilience.postgres` (`load_gold`), `gdp_resilience.postgres_cli` (`apply`, `verify`) and `gdp_resilience.deploy_cli` (`prepare`, `preview`, `publish`, `verify`) | `analytics` |
| `gdp_resilience.postgres`, `gdp_resilience.reader` and `gdp_resilience.deploy`, and the commands that connect: `gdp-resilience-postgres` (`init-schema`, `apply`, `verify`) and `gdp-resilience-deploy` (`init-schema`, `publish`, `verify`) | `postgresql` |
| `gdp_resilience.reader_api`, `gdp_resilience.reader_cli` | `serving`, which also installs the DuckDB that the reader's Gold check needs |
| `gdp_resilience.deploy`, `gdp_resilience.deploy_cli` (`prepare --backend r2`) | `s3`, through connectors' `S3BlobStore` |
| **P6-4 ONS refresh and monitoring** | |
| `ons_pay.curation`, `ons_pay.curation_cli`; `ons_pay.refresh`, `ons_pay.refresh_cli` and `ons_pay.transform`, `ons_pay.transform_cli`, except previews (`--dry-run`) and load-only runs | `analytics` or `serving` (DuckDB) |
| `ons_pay.catalog` (queries and table checks), `ons_pay.monitoring.monitor`, `ons_pay.monitoring.monitor_cli` | `analytics` or `serving` (DuckDB) |
| `ons_pay.refresh_cli`, `ons_pay.transform_cli`, `ons_pay.monitoring.load_verification_cli` (`--backend s3`) | `s3`, through connectors' `S3BlobStore` |
| **P6-5a ONS publication** | |
| `ons_pay.publish_plan`, `ons_pay.publish_plan_cli`, `ons_pay.publish_cli` (every operation rebuilds the plan from the Gold files) | `analytics` or `serving` (DuckDB) |
| `ons_pay.publish_cli` (`--apply`, `--verify` with `--sink postgresql`) | `postgresql` |
| `ons_pay.publish_cli` (`--apply`, `--verify` with `--sink mongodb`) | `mongodb` |
| **P6-5b ONS serving and releases** | |
| `ons_pay.api` (building the app), `ons_pay.serving_cli` (serving) | `serving` (FastAPI, pydantic, uvicorn and DuckDB) |
| `ons_pay.compare`, `ons_pay.compare_cli`; `ons_pay.release_store` (status, activation and rollback check the curated tables, and promotion compares) | `analytics` or `serving` (DuckDB) |
| `ons_pay.postgres_catalog`, `ons_pay.api` and `ons_pay.serving_cli` with the PostgreSQL backend | `postgresql` |
| **P6-6 ONS alerting** | |
| `ons_pay.monitoring.release_health` (assessments), `ons_pay.release_cli` (`assess`, and `status`, `activate` and `rollback` as for the release store; the history reads and the validations need no extra) | `analytics` or `serving` (DuckDB) |
| **P6-7 Promotion** | |
| `promotion.neon` (`preview-gdp`, `publish-gdp`, `verify-gdp`, `preview-ons`, `publish-ons`, `verify-ons`), `ons_pay.postgres_cli` (`--apply`) | `analytics` or `serving` (DuckDB) |
| `promotion.neon` (`status`, `init-schema`, `publish-gdp`, `verify-gdp`, `publish-ons`, `verify-ons`), `ons_pay.postgres_cli` (`--apply`) | `postgresql` |
| **P6-8 Economic dashboard** | |
| `economic_dashboard.bundle` (without `--local-archive`) | `s3`, through connectors' storage roles |
| `scripts/economic_dashboard_bundle.mjs` | none: it needs Node.js and Git |
| **P6-9 Research refresh** | |
| `research_refresh.refresh` (`refresh`), `research_refresh.cli` (`apply`), `archive.adapters`, and `research-data` (`archive-gdp`, `archive-ons`) | `analytics` or `serving` (DuckDB) |
| `research_refresh.cli` (`--archive-backend r2`, `--raw-backend r2`), `research-data` (`--backend r2`) | `s3`, through connectors' storage roles |
| **P6-10 Composed CLI** | |
| `tidb` (the operations that connect) | `tidb` or `mysql` (PyMySQL) |
| `mongodb` (the operations that connect) | `mongodb` (PyMongo) |
| `motherduck` (the operations that connect, and `query`) | `motherduck` (DuckDB and pyarrow) |
| `gcp`, `bigquery` and `firestore` (the operations that connect) | `gcp`, or `bigquery` or `firestore` (google-auth and the service's client library) |
| the provider commands' operations on a pinned table (`publish`, `verify`, `tiflash`, `reconcile`, `compare`, `query`), which read it with pyarrow | `parquet`, or `motherduck`, `bigquery` or `gcp`, which include it |
| `generic-curate` (curating, not `--plan`), `partitioned-data` (`archive`) | `analytics` or `serving` (DuckDB) |
| `generic-curate`, `raw-data`, `raw-inventory` and `partitioned-data` (`--backend r2`) | `s3`, through connectors' storage roles |

## Command line

```sh
data-platform-pipelines <command> [arguments ...]
```

The commands keep the names they have in the lab's `data-platform-lab` command line, and each
arrived with the pull request that moved its module, or for the composed commands below, that
composed it (the comments in [`cli/main.py`](src/data_platform_pipelines/cli/main.py) list
them). The dispatcher imports a command's module only when that command runs, so `--help` never
loads a driver. An unknown command exits with status 2 and lists the commands there are (36 in
version 0.3.0; shortened here):

```text
data-platform-pipelines: error: unknown command 'no-such-command'. Commands: bigquery, config, ..., research-refresh, tidb.
```

### Composed commands

Eleven commands (P6-10) move no module: the lab's command line already runs connectors' and
the lakehouse's own commands, through modules that are `sys.modules` aliases of them, and here
[`cli/composed.py`](src/data_platform_pipelines/cli/composed.py) runs the same commands under
the same names, with every argument unchanged:

| Command | Runs | The lab's module, an alias of it |
|---|---|---|
| `config` | `data_platform_connectors.cli.config` | `data_platform_lab.config.cli` |
| `gcp`, `bigquery`, `firestore` | `data_platform_connectors.cli.google` | `data_platform_lab.gcp.cli` |
| `mongodb` | `data_platform_connectors.cli.mongodb` | `data_platform_lab.mongodb.cli` |
| `motherduck` | `data_platform_connectors.cli.motherduck` | `data_platform_lab.motherduck.cli` |
| `tidb` | `data_platform_connectors.cli.tidb` | `data_platform_lab.tidb.cli` |
| `generic-curate` | `data_platform_lakehouse.curation.cli` | `data_platform_lab.curation.generic_cli` |
| `raw-data` | `data_platform_lakehouse.raw.cli` | `data_platform_lab.research.raw_cli` |
| `raw-inventory` | `data_platform_lakehouse.raw.inventory_cli` | `data_platform_lab.research.inventory_cli` |
| `partitioned-data` | `data_platform_lakehouse.archive.partitioned_cli` | `data_platform_lab.research.partitioned_cli` |

The provider commands (`gcp`, `bigquery`, `firestore`, `mongodb`, `motherduck`, `tidb`) sit
below the lakehouse yet read pinned tables through its pinned-source resolver, and `motherduck
query --parquet-out` writes through its verified Parquet export. The lab's command line installs
both when it is imported; here a provider command installs them when it runs, unless the caller
installed its own first, which is then the one used. Importing the dispatcher, or running
`config` or a lakehouse command, installs nothing.

Nothing here registers a provider, sets a deployment's default or reads an environment file.
The lab's package root registers its providers, sets the TiDB default database and its own
research cache as the provider commands' default `--cache-root`, and registers the resolver of
its source contracts. So, until a composition root registers the same, four outcomes differ from
the lab's (`tests/test_lab_compatibility_cli.py`): the `--provider` choices of `config quota`
are the registered providers, none here; `TIDB_DATABASE` is a required setting, as in
connectors; the default `--cache-root` is connectors' own; and `raw-data --contract` finds no
contract resolver, since the lab's source contracts stay in the lab. It then exits with status
1, as the lab's command does when resolution fails, with one line saying that no raw contract
resolver is registered and that a composition root must register one; the lakehouse's own
command raises its `RegistryError` instead.

Eight commands of the lab's command line stay in the lab, since neither connectors nor the
lakehouse provides them: `benchmark`, `broker`, `iceberg` (the lakehouse has the Iceberg
catalogue and store, not the command), `metadata`, `recovery`, `storage`, `stream` and
`warehouse`.

## Moving code from data-platform-lab

[`tools/extract.py`](tools/extract.py) copies lab modules, their tests and other files into this
repository mechanically, from a local Git mirror of the lab at an explicit commit, and proves
what changed. [`tools/module_map.toml`](tools/module_map.toml) says where everything goes:

- `[aliases]`: lab modules that are already `sys.modules` aliases of a core or connectors module,
  generated from the lab by `extract.py aliases --write`;
- `[moves.<PR>]`: lab module -> module here, one group per pull request;
- `[equivalents]`: lab modules that a module here replaces without being a copy (the lab's
  command line), and from P6-9 the lab modules that moved to `data-platform-lakehouse`;
- `[files.<PR>]`: scripts and configuration files -> their path here;
- `[test_support.<PR>]`: lab test modules whose helpers moved to `tests/support/`.

```sh
git clone --mirror https://github.com/DiogoRibeiro7/data-platform-lab.git ../lab.git
mirror="--mirror ../lab.git --commit <source commit>"

python tools/extract.py aliases $mirror --check
python tools/extract.py check $mirror --package data_platform_pipelines
python tools/extract.py move $mirror --package data_platform_pipelines --group P6-1 --dry-run
python tools/extract.py move $mirror --package data_platform_pipelines --group P6-1
python tools/extract.py tests $mirror --package data_platform_pipelines test_local_run_guard.py
python tools/extract.py files $mirror --package data_platform_pipelines --group P6-1
python tools/extract.py diff $mirror --package data_platform_pipelines ingestion.registry_handoff
```

`move` copies each module into `src/data_platform_pipelines`, together with the SQL and other
resources it loads through `importlib.resources`, and changes nothing but:

- import statements of `data_platform_lab`, rewritten through `[aliases]`, then `[moves]`, then
  `[equivalents]`; a name that a lab package only re-exports is imported from the module that
  defines it;
- the package strings of `importlib.resources` calls and the module names of
  `importlib.import_module` calls;
- in test files (`tests`), also the dotted strings that name lab modules, such as
  `monkeypatch.setattr` and `mock.patch` targets.

An import that none of these tables covers stops the command before anything is written, and
every such import is listed with its line. For every copy the tool prints a normalised diff
(each import statement reduced to one binding per line, sorted by the name it binds; every other
line compared verbatim), a verdict recomputed from the source and the map alone, warnings (the
lab's name left in a docstring or string, a module imported that has not moved yet) and the rows
to paste into PROVENANCE.md. Run `diff` again after Ruff has sorted the imports: the verdict
still holds. Each extraction pull request's description includes that diff.

## Documentation

The pipeline documents in [`docs/`](docs) are copied from `data-platform-lab` at `41d96ff`, with
deployment identifiers neutralised and links to the lab pinned to that commit;
[PROVENANCE.md](PROVENANCE.md#p6-d-docs) lists each one and what changed. Their command lines are
the lab's (`data-platform-lab <command>`); `data-platform-pipelines` has the same command names,
and a note under each page's title names those it has.

| Group | Documents |
|---|---|
| Registry ingestion | [canonical registry ingestion](docs/registry-handoff-ingestion.md), [registry ingestion to R2](docs/registry-ingestion.md), [raw registry files from R2](docs/raw-registry-mirror.md), [registry and mirror reconciliation](docs/raw-mirror-inventory.md) |
| GDP resilience | [Bronze ingestion](docs/gdp-resilience-ingestion.md), [Silver](docs/gdp-resilience-silver.md), [Gold](docs/gdp-resilience-gold.md), [PostgreSQL publication](docs/gdp-resilience-postgres.md), [research reader](docs/gdp-resilience-reader.md), [deployment](docs/gdp-resilience-deployment.md) |
| ONS pay: data path | [curated tables](docs/ons-pay-analytics.md), [refresh and backfill](docs/ons-pay-refresh.md), [saved refresh jobs](docs/ons-pay-refresh-jobs.md), [job status](docs/ons-pay-job-status.md), [S3 raw storage](docs/ons-pay-s3-storage.md), [load verification](docs/ons-pay-load-verification.md), [offline transform](docs/ons-pay-offline-transform.md) |
| ONS pay: publication and serving | [portable publishing](docs/ons-pay-portable-publishing.md), [PostgreSQL workflow](docs/ons-pay-postgres-workflow.md), [PostgreSQL research clients](docs/ons-pay-postgres-research.md), [persistent PostgreSQL datasets](docs/persistent-postgres-datasets.md), [serving API](docs/ons-pay-serving.md), [local demo](docs/ons-pay-publishing-demo.md), [release readiness](docs/ons-pay-publishing-readiness.md), [release notes](docs/ons-pay-publishing-release-notes.md) |
| ONS pay: releases, monitoring and alerting | [release lifecycle](docs/ons-pay-release-lifecycle.md), [release comparison](docs/ons-pay-release-comparison.md), [release health](docs/ons-pay-release-health.md), [release-health history](docs/ons-pay-release-health-history.md), [monitoring](docs/ons-pay-monitoring.md), [Prometheus and Grafana](docs/ons-pay-alerting.md), [history-based alerts](docs/ons-pay-history-alerting.md), [policy replay](docs/ons-pay-history-replay.md), [policy comparison](docs/ons-pay-alert-policy-comparison.md), [policy gates](docs/ons-pay-alert-comparison-gates.md), and the examples in [`docs/examples/`](docs/examples) |
| Economic dashboard | [integration](docs/economic-dashboard-handoff.md), [central refresh pilot](docs/economic-dashboard-refresh.md) |
| Research proposals | [`docs/proposals/`](docs/proposals): the design notes of the registry-ingestion recipes, one per dataset (31) |

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
Depend on a tag, and your lockfile records the resolved commit. The package depends on
`data-platform-core`, `data-platform-connectors` and `data-platform-lakehouse` by Git tag as well
(core and connectors `v0.2.1`, lakehouse `v0.3.1`), so installing it needs Git and GitHub access. A
project that also depends on core, connectors or the lakehouse must pin the same tags, since two
tags of one package cannot be installed together.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-pipelines = { git = "https://github.com/DiogoRibeiro7/data-platform-pipelines.git", tag = "v0.4.2" }
# or, with drivers as extras (any of analytics, serving, postgresql, mongodb, s3, mysql, tidb, motherduck, bigquery, firestore, gcp, parquet):
# data-platform-pipelines = { git = "https://github.com/DiogoRibeiro7/data-platform-pipelines.git", tag = "v0.4.2", extras = ["serving"] }
```

pip:

```sh
pip install "data-platform-pipelines @ git+https://github.com/DiogoRibeiro7/data-platform-pipelines.git@v0.4.2"
pip install "data-platform-pipelines[serving,mongodb] @ git+https://github.com/DiogoRibeiro7/data-platform-pipelines.git@v0.4.2"
```

Python 3.11 to 3.14.

## Development

```sh
poetry sync --all-extras
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy src tests tools
poetry run pytest -q
```

No test needs credentials, network access or a running service. The extraction tool is tested
on the small fictional source tree in [`tests/tools/fixtures`](tests/tools/fixtures), without a
lab mirror. CI runs the checks on Python 3.11 to 3.14 on Linux and on Windows at both ends of
that range, builds the wheel and sdist, and imports every module from the wheel in a clean
environment, once without extras and once with each of `analytics`, `serving`, `postgresql`,
`mongodb`, `s3`, `tidb` and `gcp`. The live tests, which need local PostgreSQL, MongoDB or
S3-compatible services, run in the manual [integration workflow](.github/workflows/integration.yml).

## Licence

[PolyForm Noncommercial License 1.0.0](LICENSE), since 2026-12-10. Any noncommercial use is
permitted, including personal research and use by educational, public research and government
institutions. Commercial use needs a separate licence from the copyright holder
([DiogoRibeiro7](https://github.com/DiogoRibeiro7)).

Releases up to and including `v0.4.1` were published under the MIT License, carried over from
`data-platform-lab`, and remain available under it.
