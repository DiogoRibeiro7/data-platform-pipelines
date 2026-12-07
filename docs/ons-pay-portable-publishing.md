> Copied from data-platform-lab at 41d96ff (docs/ons-pay-portable-publishing.md).

# Portable SQL/document publishing for ONS pay Gold data

> This repository installs the same command names under `data-platform-pipelines`; of those on this page: `ons-pay-publication-history`, `ons-pay-publication-status`, `ons-pay-publish`, `ons-pay-publish-plan`.

For a complete local example, run the [synthetic publishing demonstration](ons-pay-publishing-demo.md).
It exercises both sinks and Gold tables, durable outcomes, controlled drift and
explicit recovery without hosted services or external dataset downloads.

For retained local data, use the [persistent PostgreSQL runbook](persistent-postgres-datasets.md)
to apply versioned schemas and configure separate writer/reader identities on the
existing named volume. This does not change publication acceptance or release selection.

The optional `ons-pay-publish-plan` command models a verified, exact ONS pay
Gold vintage in two target representations: flat relational rows and nested
documents. It is a **read-only publishing preview**, not a database writer.
Neither representation requires choosing Supabase, Neon, MongoDB, DynamoDB or
another hosted provider.

See the [release-readiness checklist](ons-pay-publishing-readiness.md) for the
verified support matrix, resource limits and production gaps.

The `ons-pay-publish` operator command uses these plans for explicit PostgreSQL
or MongoDB-compatible publication and independent verification. Both representations
come from the **same curated Parquet artifact**, with source pins, stable identities,
schemas and null semantics preserved, and no automatic `latest` selection.

## Prepare a pinned vintage

First [ingest](registry-handoff-ingestion.md) and
[curate](ons-pay-analytics.md) an ONS pay vintage. Use the complete 40-character
registry commit and 64-character source SHA-256 from its successful curation
receipt. Then, from `python/`:

```bash
poetry install --extras serving

# Flat, typed JSON rows for a future relational SQL table.
poetry run data-platform-lab ons-pay-publish-plan \
  --data-root ../data \
  --registry-commit COMMIT_SHA40 \
  --source-sha256 SOURCE_SHA256 \
  --table geography_year --shape relational

# Nested, stable-key documents for a future document database.
poetry run data-platform-lab ons-pay-publish-plan \
  --data-root ../data \
  --registry-commit COMMIT_SHA40 \
  --source-sha256 SOURCE_SHA256 \
  --table local_authority_yoy --shape document
```

The two supported Gold tables are:

| Table | Natural business grain | Notes |
| --- | --- | --- |
| `geography_year` | `(geography, pay_year)` | Unweighted distribution across areas in a geography type/year; **not** a population-weighted national estimate |
| `local_authority_yoy` | `(area_code, reference_date)` | Local authority annual pay and only strictly adjacent year-on-year comparisons; gaps remain null |

Every projected record has a stable SHA-256 identifier computed from schema
version, dataset, table, **full vintage** and natural business grain. The
same source observation has the **same record ID** in both representations;
two distinct vintages get distinct IDs, even if their business keys match.
Duplicate or null business keys are rejected.

## Operator publishing CLI

`data-platform-lab ons-pay-publish` provides a summary-only operator workflow
over the same planner, publishing adapters, reconciliation reports and acceptance
gate. All invocations require explicit `--model-version 1`, `--registry-commit`,
`--source-sha256`, `--table` and `--sink` (`postgresql` or `mongodb`). The two
operation flags `--apply` and `--verify` are mutually exclusive; omitting both
previews the plan. Abbreviated flags are rejected.

From `python/`, prepare your source pins and choose one operation:

```bash
poetry install --extras serving

# Summary preview: no sink connection, credentials, driver import or file writes.
poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql

# Supply ONS_PAY_POSTGRES_DSN, DATABASE_URL_UNPOOLED or DATABASE_URL; alternatively,
# append --env-file ../.env.local to load the URLs written by `neon deploy`.
# Publish, commit, read the full vintage back, and require the acceptance gate.
poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql --apply

# Independent read-only check: never publishes, creates tables or repairs drift.
poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql --verify
```

Preview uses the existing in-memory DuckDB/Parquet validation; it opens no
PostgreSQL or MongoDB connection and does not access connection settings.
`--max-rows` retains the planner's 1–100000 source-row budget. For a
record-by-record source preview, the existing `ons-pay-publish-plan` command
is unchanged.

### Connection settings and ownership

| Sink | Required environment | Fixed destination |
| --- | --- | --- |
| `postgresql` | `ONS_PAY_POSTGRES_DSN`; alternatively Neon's `DATABASE_URL_UNPOOLED` or `DATABASE_URL` | `ons_pay_geography_year` or `ons_pay_local_authority_yoy` |
| `mongodb` | `ONS_PAY_MONGODB_URI`, `ONS_PAY_MONGODB_DATABASE` | Same fixed collection names, in the explicitly configured database |

There are no default credentials or connection-string CLI flags. With PostgreSQL,
`--env-file PATH` optionally reads only `DATABASE_URL_UNPOOLED` and `DATABASE_URL`
from Neon's `.env.local` (other Neon secrets, including Auth, are ignored). Explicit
process environment variables win over file values; within each source the
publisher prefers `ONS_PAY_POSTGRES_DSN`, then the direct `DATABASE_URL_UNPOOLED`,
then the pooled `DATABASE_URL`. The direct URL is recommended for this workflow
because it may create tables and configure session-level timeouts. The file is
read only for `--apply` and `--verify`; preview never opens it. A missing or
malformed file produces a sanitized configuration error, never its contents.
For a branch-safe walkthrough, see [Neon integration](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/neon-integration.md).

Database
clients are loaded only for an apply/verify operation. Psycopg is supplied by
the existing project dependencies. PyMongo remains optional; install it in
your environment before selecting MongoDB. For example, in a disposable
local environment:

```bash
poetry install --extras "serving mongodb"

# Set ONS_PAY_MONGODB_URI and ONS_PAY_MONGODB_DATABASE in your environment.
poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table geography_year --sink mongodb --apply

# Use the same pins, table and sink with --verify for a separate read-only check.
```

The CLI closes the connections it creates on success or failure. PostgreSQL
uses `autocommit=False`, and verification sets the owned connection to read-only.
Psycopg's connect timeout is 10 seconds; MongoDB selection/connect timeouts
are 10 seconds and its socket timeout is 30 seconds. These are not whole-workflow
deadlines. CLI-owned MongoDB clients explicitly disable `retryReads` and
`retryWrites`, overriding URI retry options, so failures require an operator action.
No indexes, background retry loops or automatic repairs are added.
MongoDB read concern can be configured through the connection settings as
appropriate for the deployment.

Python callers and offline tests can call `publish_cli.main(argv, environ=...)`
with an injected settings mapping, or pass `postgres_connection=...` or
`mongo_collection=...`. Supplied handles bypass credential loading and remain
caller-owned, including transaction cleanup. Apply requires a handle supporting
both existing writer and reader protocols; verify only requires the reader.

### PostgreSQL statement and lock timeouts

Use `--statement-timeout-ms` and `--lock-timeout-ms` to bound SQL execution and
lock waits on a CLI-owned PostgreSQL connection. Both accept integer milliseconds
from **1 to 2147483647**. Omitted flags preserve the server/DSN settings; explicit
values override only the selected setting and preserve other options such as
`search_path`.

```bash
# From python/, using the same exact source pins as the reviewed preview.
poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit COMMIT_SHA40 --source-sha256 SOURCE_SHA256 \
  --table geography_year --sink postgresql --apply --record-evidence \
  --statement-timeout-ms 30000 --lock-timeout-ms 5000
```

The same timeout flags work with `--verify`. Preview validates the values without
opening a connection. The flags are rejected for MongoDB and for apply/verify
with a borrowed `postgres_connection`; callers configure their own handles.

[PostgreSQL applies the statement limit to each SQL statement and the lock limit
to each lock acquisition](https://www.postgresql.org/docs/18/runtime-config-client.html#GUC-STATEMENT-TIMEOUT).
Choose a shorter lock timeout when both are set. Limits remain active after the
publication commit, including during read-back. They do not bound local planning,
total workflow duration, or network waits.

A timeout returns the existing sanitized `database_error` JSON and exit **4**.
Write failures attempt rollback; a timeout during read-back can occur after rows
have committed. Neither case grants acceptance. With `--record-evidence`, the
outcome is recorded as failed. Inspect the sink and resolve contention before an
explicit replay with the same pins and a new attempt UUID.

### Revalidation, JSON and exit codes

After connecting and immediately before sink I/O, the CLI rebuilds the plan
from the local curated receipt and all verified Silver/Gold artifacts. It
rejects any difference from the initial plan. The adapter then revalidates and
snapshots the in-memory records before writing. Local files are assumed to
have a trusted single writer; this is not a filesystem lock or authentication.

Except for `--help`, the command prints one JSON object to stdout on both
success and expected failure. Errors do not echo raw arguments, driver
exceptions, source/sink values, connection settings or record identifiers.

| JSON field | Meaning |
| --- | --- |
| `schema_version` | Operator result schema, currently `1` |
| `operation`, `sink`, `table`, `vintage` | Selected operation and validated source pins; unavailable information is `null` |
| `target_id` | Optional non-secret operator label, included only when `--target-id` is supplied; not a verified server identity |
| `baseline` | With `--verify --baseline-attempt-id`, the validated historical `attempt_id`, `record_sha256` and `accepted_at`; current status and reconciliation describe the fresh read |
| `status` | `previewed`, `accepted`, `verified`, `rejected`, or `failed` |
| `counts` | Source, successfully applied and observed row counts; unknown/not applicable is `null` |
| `fingerprints` | Source artifact, source plan, expected sink and observed sink SHA-256; unobserved hashes are `null` |
| `reconciliation` | Pass/fail and counts of missing/unexpected records, changed records and changed fields; no record-level detail |
| `acceptance` | Existing gate's evidence only for a successful apply; otherwise `null` |
| `error` | Stable error `code` and sanitized message; `null` on success |

| Exit | Meaning | Error codes |
| --- | --- | --- |
| `0` | Preview completed, publication accepted, or verification passed | None |
| `2` | Invalid syntax, source pins/files/limits, missing settings or dependency | `invalid_arguments`, `source_validation_failed`, `configuration_error` |
| `3` | Drift, unsafe/malformed sink data, or rejected acceptance evidence | `reconciliation_failed`, `acceptance_rejected` |
| `4` | Connection, database write/read, or owned-client cleanup failed | `database_error` |
| `5` | Evidence recording, history inspection, or accepted-baseline validation failed | `evidence_error` |

A successful `--verify` has status `verified` and `acceptance: null`: it has
no write receipt and cannot fabricate publication acceptance. Evidence is persisted
only with the explicit `--apply --record-evidence` option described below.
No operation activates a release. Redirecting stdout also remains available.

An error does not mean the database is unchanged. PostgreSQL commits before
read-back; MongoDB replacements are individually atomic but the batch is not.
If a write fails partway, `counts.applied` remains `null` because no complete
receipt exists. A read or close failure may occur after all writes completed.
If PostgreSQL commits but the connection loses the acknowledgment, a subsequent
rollback cannot undo that commit. The outcome remains failed and unaccepted;
it does not prove that the target is unchanged.
Inspect the target and source first, then explicitly repeat `--apply` with the
same exact pins to replay idempotently. Unexpected extra records remain a
reconciliation failure: replay does not delete them. Concurrent sink writers
can invalidate a checked snapshot; configure isolation/read concern and access
control separately.

Run the offline CLI tests and the existing opt-in integration entry point:

```bash
poetry run pytest -q tests/test_ons_pay_publish_cli.py
# Start a disposable local PostgreSQL service and set ONS_PAY_POSTGRES_DSN.
ONS_PAY_LIVE_POSTGRES=1 poetry run pytest -q tests/test_ons_pay_publish_postgres_live.py
```

The PostgreSQL CI workflow exercises both Gold tables through real CLI-owned
connections, including replay, read-only verification, controlled drift and
explicit recovery. The optional MongoDB workflow exercises the actual PyMongo
driver, CLI-owned connections, server-rejected partial writes, drift, explicit
recovery and durable outcomes for both tables, as described below.

### Disposable local MongoDB integration

The `mongodb` Compose profile provides **MongoDB 9.0.4** independently of the
default platform services. Its host binding is loopback only, with a configurable
port to avoid an existing installation. Data lives in container tmpfs and is
discarded when the service stops. This unauthenticated standalone instance is
for disposable local tests only; no hosted account or credentials are needed.
PyMongo is installed only with the `mongodb` Python extra.
The server pin includes the [Ubuntu kernel-detection fix](https://jira.mongodb.org/browse/SERVER-131779)
needed by current GitHub-hosted runners; no kernel safety checks are bypassed.

Run from the repository root on Linux or WSL (durable evidence needs POSIX
locks and directory fsync):

```bash
# Choose an unused port; omit this export to use 27017.
export ONS_PAY_MONGODB_PORT=27028
docker compose -p ons-pay-mongodb-test --profile mongodb up -d --wait mongodb
(
  cd python
  poetry install --no-interaction --extras "serving mongodb"
  ONS_PAY_LIVE_MONGODB=1 \
    ONS_PAY_MONGODB_URI="mongodb://127.0.0.1:${ONS_PAY_MONGODB_PORT:-27017}" \
    poetry run pytest -q tests/test_ons_pay_publish_mongodb_live.py
)
# This project name scopes cleanup to the disposable integration service.
docker compose -p ons-pay-mongodb-test --profile mongodb down -v
```

Without `ONS_PAY_LIVE_MONGODB=1`, the tests skip without importing PyMongo or
connecting. An opted-in run requires the driver and a reachable server; these
are failures rather than skips when missing. Each test creates and finally
drops its own `ons_pay_test_<UUID>` database. Tests ignore
`ONS_PAY_MONGODB_DATABASE`, reject credentials and hosted URI targets, and
accept only loopback or the Docker-network service name `mongodb`.
The [MongoDB integration workflow](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/.github/workflows/mongodb-integration.yml)
uses the same profile and tests, with teardown even on failure.

The live suite checks exact document contents and scalar types, deterministic
IDs, all source pins, repeated publication, missing/extra/altered documents,
and isolation when either source SHA or registry commit changes. A temporary
server-side collection validator rejects the second document after the first
has been acknowledged. Removing that injected failure does not resume work:
an explicit replay of the same pinned plan is required. CLI tests persist
`failed`, `rejected` and `accepted` outcomes and prove earlier records remain
unchanged. Reusing a failed attempt UUID returns its historical failure;
recovery uses a new attempt UUID with the same plan. Unexpected documents
remain a rejection until explicitly removed by the operator; publication
never deletes them automatically.

This is **not a multi-document transaction or snapshot guarantee**. Each
replacement is individually atomic, and other readers can see a partial batch.
The standalone test service uses acknowledged writes and primary reads with
one writer per test. Production callers must prevent concurrent modifications
during publication and reconciliation and configure acknowledged write concern
and read consistency for their topology. An ordinary cursor, including one
using majority read concern, does not by itself establish a whole-workflow
snapshot. Replica-set failover, secondary reads and session/transaction wrappers
are outside this test's guarantees; the CLI does not create those sessions.
Injected clients must also disable driver retries if explicit recovery is required.
See MongoDB's [atomicity documentation](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)
and [PyMongo operation configuration](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/crud/configure/).

## Durable publication evidence

Add `--record-evidence` to an explicit publication to record one final outcome
under `data-root/manifests/ons_pay_publication/<SHA256>.json`. This extends the
existing manifest contract; it has no active pointer, activation, rollback,
scheduler or replacement for the manual ONS release lifecycle.

```bash
# Generate the UUID once and retain it with the operation request.
ATTEMPT_ID="$(python -c 'from uuid import uuid4; print(uuid4())')"

poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql \
  --apply --record-evidence --attempt-id "$ATTEMPT_ID" --target-id local-postgres

# Inspect this attempt independently of source files and database credentials.
poetry run data-platform-lab ons-pay-publication-history \
  --data-root ../data --attempt-id "$ATTEMPT_ID"

# Validate the entire archive and show the latest 20 records.
poetry run data-platform-lab ons-pay-publication-history --data-root ../data --last 20

# Show the latest 20 outcomes for one configured target.
poetry run data-platform-lab ons-pay-publication-history \
  --data-root ../data --target-id local-postgres --last 20
```

The same flags work with `--sink mongodb`. Omitting `--attempt-id` generates a
new UUID for each invocation. The CLI adds an `evidence` object to its usual JSON:
`attempt_id`, `record_sha256` and `replayed`. Without `--record-evidence` or
`--target-id`, output and filesystem behavior remain unchanged. Evidence flags with preview or
`--verify` are rejected before any I/O. Invalid arguments or an initially
unverifiable source cannot produce a source-backed record; recording begins
only after the initial source plan is verified and archive preflight succeeds.

### Target labels

Use `--target-id` to associate a publication with a configured target, for example
`local-postgres` or `local-mongo`. Labels have 1–64 lowercase ASCII letters,
digits, underscores or hyphens and start with a letter. Invalid labels fail with
exit `2` before source, archive or database I/O, without echoing the supplied value.
Choose a non-secret label: it is printed in JSON and stored verbatim in evidence.
Do not supply credentials, connection strings or sensitive names.

The label is operator-supplied metadata. It does not choose a connection, verify
its configuration, or authenticate a physical database. Keep a stable association
between each label and its database/schema configuration, and use a different
label when that target changes. PostgreSQL and MongoDB use their existing
connection settings; caller-owned handles remain supported. Preview and `--verify`
also accept the label, without creating evidence or changing their I/O behavior.

Labeled evidence uses manifest `schema_version: 2`, which requires `target_id`.
Unlabeled publications continue to write the original version `1` format. Both
versions can coexist in an archive; reading does not migrate or rewrite records.
The CLI result envelope remains version `1`, with `target_id` as an optional field.
Older software that understands only version `1` manifests rejects archives
containing version `2`; upgrade archive readers before recording labeled attempts.

An attempt UUID is unique across the entire archive. A historical retry must
match its original target ID, including its presence or absence. Adding a label
to an unlabeled attempt, omitting one from a labeled attempt, or changing it exits
`5` before connecting. Use a new UUID for a different target or a fresh execution.
The target ID participates in the manifest content hash and immutable retry checks;
it does not change dataset IDs, source/sink fingerprints or acceptance-gate inputs.

History's `--target-id` filter applies before `--last`, after validating every
record. Unlabeled records do not match a target filter. Combining `--attempt-id`
with `--target-id` returns the attempt only if its label matches; otherwise the
result is empty. History still opens no source files or database connections.

### Verify a recorded publication

Add `--baseline-attempt-id` to `--verify` to check the current sink against a
specific accepted publication. Keep the original source pins, sink, table and
target label explicit:

```bash
poetry run data-platform-lab ons-pay-publish \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql --target-id local-postgres \
  --verify --baseline-attempt-id "$ATTEMPT_ID" \
  --statement-timeout-ms 30000 --lock-timeout-ms 5000
```

The command validates the entire archive and requires the selected attempt to
be `accepted`. Its sink, table, full vintage, target label, source artifact hash,
source plan hash, row count and independently recomputed expected sink hash must
match the current verified plan. A missing, corrupt, failed, rejected or mismatched
baseline exits `5` before opening a database connection. Invalid option combinations
or a malformed UUID exit `2` before source or archive I/O. This option requires
`--verify` and cannot be combined with publication or evidence-writing options.

Both version `1` and version `2` manifests are supported. For an unlabeled baseline,
omit `--target-id`; for a labeled one, supply the exact stored label. The label
still relies on the operator's database configuration and does not authenticate
the connected server. The source artifacts must remain available and valid;
missing or altered source files exit `2` rather than using the archive as a dataset.

After baseline validation, the existing reconciler reads the current sink. A
matching observation exits `0` with `status: verified`; drift exits `3`; database
or connection-cleanup failures exit `4`. `acceptance` is always `null`, and
`counts.applied` is `null`. The optional `baseline` object links the result to the
historical record; its `accepted_at` is the original attempt's end time, not the
time of this verification. Presence of this reference alone does not mean the
fresh check passed: inspect `status`, `error` and `reconciliation`.

Verification creates no archive directories, locks, records or sink writes and
does not change the release pointer. Drift leaves the earlier accepted record
unchanged and never triggers automatic repair. A historical apply retry still
returns its saved outcome without sink I/O; use this verification option when a
fresh check tied to that outcome is required. Results describe the current read,
not a guarantee against subsequent database changes. Scheduling and retaining
verification JSON remain operator-managed.

### Publication status and freshness

Use `ons-pay-publication-status` for scheduled checks of saved outcomes. It needs
only the local evidence archive, so it also works after curated artifacts have
been removed and without optional analytical or database clients:

```bash
poetry run data-platform-lab ons-pay-publication-status \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql --target-id local-postgres \
  --max-age-hours 24
```

The selection is exact: model version, registry commit, source hash, sink, table
and target label must match. Omitting `--target-id` selects only unlabeled version
`1` records; it does not combine all targets as an unfiltered history listing does.
The entire archive is validated before selection, without a recent-record cutoff.
Corruption or duplicate attempt IDs on another target still fail the check.

The latest attempt is selected by its recorded end time. An older accepted
attempt cannot hide a newer failed or rejected one. A new accepted attempt can
restore an OK status while preserving the older outcomes. `--max-age-hours` must
be positive and finite; an accepted attempt exactly at the threshold passes.
Omitting it disables the age check.

| Status | Reason | Exit |
| --- | --- | --- |
| `ok` | `latest_attempt_accepted`: one latest accepted attempt, within the configured age limit | `0` |
| `alert` | `latest_attempt_failed` or `latest_attempt_rejected` | `1` |
| `alert` | `stale`: latest accepted attempt exceeds the age limit | `1` |
| `unavailable` | `no_attempts`: no saved outcome matches the exact selection | `1` |
| `unavailable` | `future_timestamp`: the latest end time is later than the check time | `1` |
| `unavailable` | `ambiguous_latest_attempt`: multiple attempts share the latest end time | `1` |

Invalid arguments exit `2`; an unreadable, corrupt, unsafe or over-capacity archive
exits `5`. These errors contain fixed diagnostics and do not emit a status report.
A missing archive produces `no_attempts` without creating directories. Configure
your scheduler to treat every nonzero exit as requiring attention.

JSON reports include `schema_version: 1`, `operation: publication_status`, UTC
check time, exact selection, age policy and counts of accepted/rejected/failed
attempts. `latest_attempt_count` reports how many attempts share the latest end
time. A unique latest attempt includes its UUID, content hash, outcome, end time,
age in hours and fixed failure code; otherwise `latest_attempt` is `null`.
These are attempt counts, not dataset row counts.

This command observes historical evidence. It does not access source artifacts,
connect to a database, verify present sink contents, or create acceptance.
Use `--verify --baseline-attempt-id` for a fresh drift check. It creates no locks,
records, release changes or schedules. Concurrent appends may change the next
observation; trusted clocks, archive ownership, target mapping and scheduling
remain operator responsibilities. Existing archive size and integrity limits apply.
In-progress attempts and database writes without saved outcomes are not observable
from this archive.

The library function `observability.ons_pay_publication_status.publication_status`
accepts the same selection and optional age threshold, plus an optional aware
`checked_at` datetime for deterministic checks. It returns a
`PublicationStatusReport` with `to_dict()`. `PublicationArchive.matching_history`
provides the underlying read-only exact-selection query without an age policy.

### Publication status metrics

`ons-pay-publication-status --format prometheus` renders the same evaluation as
Prometheus gauges on stdout. JSON remains the default. To publish a complete
report atomically for a local textfile collector, explicitly supply `--textfile`:

```bash
poetry run data-platform-lab ons-pay-publication-status \
  --data-root ../data --model-version 1 \
  --registry-commit "$ONS_REGISTRY_COMMIT" --source-sha256 "$ONS_SOURCE_SHA256" \
  --table local_authority_yoy --sink postgresql --target-id local-postgres \
  --max-age-hours 24 --format prometheus \
  --textfile /var/lib/node_exporter/textfile_collector/ons-pay-publication.prom
```

The destination directory must already exist and be writable. This uses the
existing [atomic textfile writer](ons-pay-alerting.md#publish-a-complete-metrics-snapshot-when-requested)
and the [Node Exporter textfile collector](https://github.com/prometheus/node_exporter#textfile-collector).
It emits [Prometheus text format](https://prometheus.io/docs/instrumenting/exposition_formats/)
without sample timestamps; check and attempt times are gauge values.
The command starts no exporter or scheduler. Without `--textfile`, both output
formats remain read-only and create no directories or locks.

Every metric below has the prefix `dpl_ons_pay_publication_` and exact
`model_version`, `registry_commit`, `source_sha256`, `sink`, `table` and `target_id`
labels. An empty target label represents unlabeled legacy records. Labels contain
no attempt UUIDs, record hashes, paths or connection settings. Select a bounded
set of sources/targets and retire obsolete collector files to control series growth.

| Metric suffix | Meaning |
| --- | --- |
| `healthy` | `1` only for an `ok` archived outcome; otherwise `0`. It does not claim live sink health. |
| `checked_at_seconds` | UTC Unix time of this completed archive evaluation, including alert/unavailable results. |
| `status{state="..."}` | One gauge for each of `ok`, `alert`, `unavailable`; the current state is `1`, others `0`. |
| `reason{reason="..."}` | The current documented status reason, with value `1`. |
| `attempts{outcome="..."}` | Counts of selected `accepted`, `rejected` and `failed` attempts. These are archive gauges, not cumulative counters or row counts. |
| `latest_attempts` | Number of selected records sharing the latest end time; `0` when none match. |
| `latest_attempt_ended_at_seconds` | UTC Unix end time of a unique latest attempt; omitted if missing or ambiguous. |
| `latest_attempt_age_seconds` | Age at check time of a unique latest attempt; omitted if missing or ambiguous. Negative ages identify future-dated evidence. |
| `max_age_seconds` | The configured age threshold converted to seconds; omitted when no age policy is set. |

CLI and JSON age values remain in hours. An extremely large finite hours threshold
that overflows the seconds representation exports as Prometheus `+Inf`.

An alert or unavailable result **replaces the textfile before exiting `1`**.
An argument error exits `2`, archive validation failure exits `5`, and export
failure returns the fixed `textfile_error` diagnostic with exit `2`. These errors
emit JSON even when Prometheus was requested and preserve the previous complete
file. A `.prom` extension is required; hidden names, symlinks, symlinked parent
directories, missing parents and directory destinations are rejected. Failed
writes clean up their temporary files. Use `--textfile` rather than redirecting
stdout over a collector file, which could replace valid metrics with error JSON.

Schedule one writer per destination, with a distinct file for each exact
selection. These gauges use the same trusted-clock and local-filesystem assumptions
as the other monitoring commands. A preserved file can continue to report an
earlier success after a failed or stopped job. For example, if checks are scheduled
every minute, alert on both:

```promql
dpl_ons_pay_publication_healthy == 0
time() - dpl_ons_pay_publication_checked_at_seconds > 300
```

Also monitor missing expected series, failed scheduler jobs and collector scrape
errors: a timestamp alert cannot detect a file that has never existed. The five
minute value above is an example monitoring interval, separate from the publication
age policy. Sink drift still requires `ons-pay-publish --verify`.

### Outcomes and stored fields

| Publication `outcome` | Meaning | Manifest `status` |
| --- | --- | --- |
| `accepted` | A complete write receipt and full read-back passed the existing acceptance gate, independently rerun when constructing the record | `success` |
| `rejected` | The complete write and trustworthy read-back reached the gate, which rejected mismatched content | `failed` |
| `failed` | Validation/configuration, execution, read-back processing or client cleanup failed before an accepted or rejected final gate outcome could be established | `failed` |

Unsafe/malformed sink data that cannot produce a trustworthy comparison is a
failed attempt with `reconciliation_failed` and exit `3`; it does not claim a
completed gate rejection. A driver read error uses exit `4`. A client-close
error withholds acceptance even if writes and reconciliation completed.

The manifest reuses `pipeline_name`, `run_id`, `created_at`, `source`, `output`,
`row_count` and `status`, plus the run-metadata conventions `started_at`,
`ended_at` and `duration_seconds`. The run ID is the attempt UUID; timestamps
are UTC. The source/output fields contain logical identifiers, not file paths
or connection strings. It also stores:

- Sink type, fixed Gold table and full model/registry/source vintage.
- Source, applied and observed counts; an unknown applied count is `null` when
  no complete write receipt exists. The base manifest's `row_count` is zero in
  that case and must not be interpreted as proof that no writes occurred.
- Source artifact, source plan, expected sink and observed sink fingerprints.
- The existing compact write receipt, reconciliation summary counts, and the
  gate's acceptance evidence only for `accepted`.
- A fixed failure code for rejected/failed outcomes, without raw exceptions,
  credentials, arbitrary sink field names, record IDs or dataset rows.

### Retries, concurrency and interrupted writes

One attempt ID has one immutable final record. Repeating the CLI with the same
recorded UUID and matching source plan, sink and table returns the historical
result with `replayed: true`, its original exit code and no database I/O.
**This is not a fresh verification of the current sink.** Use `--verify` for
that check. The attempt is bound to its original observation; connection settings
are intentionally not read when returning it. Evidence records sink type and an
optional operator target label, without authenticating server identity. Operators
must retain the association between labels (or unlabeled attempt IDs) and actual
database configuration; distinct targets and new recovery actions need distinct
attempt IDs. Reusing a label with different connection settings cannot be detected
by a historical retry.

Retrying a recorded failed UUID returns that failure. To replay partial database
writes, request a new attempt ID with the same exact source pins. This creates
a new record and preserves earlier failed or accepted evidence. Reusing an ID
for a different source plan, sink, table or target label fails before connecting.

Evidence writers use a separate POSIX advisory lock to validate history and
serialize append operations. Identical persistence retries return the same
content hash; conflicting outcomes for one UUID fail without replacing anything.
The archive lock does not serialize database operations. Two concurrent CLI
calls can both perform idempotent sink writes before one detects an attempt
conflict when recording. That call exits `5`; the archive still contains only
one final record for that ID. Database publishing and local evidence are not a
distributed transaction, and the workflow does not promise exactly-once execution.

Recording follows the existing archive pattern: canonical JSON is written to a
temporary file in the target directory, flushed and fsynced, then atomically
hard-linked to its content address without replacement. Parent/record directories
are fsynced for durability. A failure before linking exposes no partial final
record. A failure after linking can leave a complete valid record whose directory
sync was not acknowledged; retrying the original attempt completes that sync.
Abandoned temporary files from a killed process are ignored by readers, not
automatically deleted. A process killed before final recording can leave database
writes without a manifest; absence of evidence never proves absence of writes.

Exit `5` means archive preparation, persistence or inspection failed. If final
persistence fails, CLI output withholds acceptance and sets the evidence hash
to `null`; existing database writes are not rolled back. Inspect history using
the original UUID before deciding to replay. No evidence error changes an older
record or the ONS release pointer. Recording requires a trusted local POSIX
filesystem with advisory locks, hard links and directory fsync (for example
Linux or WSL on a suitable local filesystem); unsupported filesystems fail closed.

### Read integrity and trust

History inspection creates no directories, locks or files and opens no database
connections. It works even if curated source artifacts are no longer present.
Every existing record is checked before filtering or limiting the result:
canonical bytes and filename hash, exact versioned schema, canonical UUID and
UTC timestamps, provenance and receipt consistency, bounded counts,
reconciliation relationships and acceptance fields. Symlinks, nonregular files,
unknown entries and multiple records for one attempt are rejected.

Each record is limited to 16 KiB, and one local archive to 10000 records;
`--last` accepts 1–10000 (default 50). Readers fail on corrupted older records
even if those records would be outside the requested window. Writers refuse a
new attempt when the archive is full. History observes an append-only set; it is
not a globally atomic snapshot across concurrent database writers.

SHA-256 checks provide **content integrity, not cryptographic authentication**.
They cannot detect deletion or a privileged writer replacing a record and
recomputing its filename, prove the identity of a database/server/operator, or
guarantee that the sink has not changed since read-back. The archive assumes
trusted local writers and filesystem ownership. Signed attestations, remote
anchoring, retention management and cross-host locks are outside this workflow.

The Python API is `PublicationArchive(data_root).record(plan, sink=...,
attempt_id=..., started_at=..., ended_at=..., receipt=..., report=..., target_id=...)`.
It invokes the existing gate; it does not accept a caller's `accepted` flag.
Pass a fixed `failure_code` and available receipt/report for an execution failure.
An exact persistence retry supplies the same inputs and timestamps.
Omit `target_id` (or use `None`) for legacy unlabeled evidence. Supply the same
optional label to `prepare` when checking an attempt before sink I/O.
`history(last=..., target_id=...)` and `get_attempt(uuid)` provide read-only inspection.
`accepted_baseline(plan, sink=..., attempt_id=..., target_id=...)` validates a matching
accepted record without locks or writes; it does not itself inspect the live sink.

```bash
poetry run pytest -q tests/test_ons_pay_publish_evidence.py
ONS_PAY_LIVE_POSTGRES=1 poetry run pytest -q tests/test_ons_pay_publish_postgres_live.py
```

## Output contract

Each invocation prints one JSON object with these fields:

| Field | Meaning |
| --- | --- |
| `schema_version` | Version of this publishing preview (`1`) |
| `dataset_id` / `table` / `shape` | Explicit source model and target representation |
| `vintage` | Exact `model_version`, `registry_commit`, `source_sha256` |
| `source_artifact_sha256` | Verified SHA-256 of the chosen Gold Parquet artifact |
| `source_rows` | Receipt row count, checked against the full projected batch |
| `records_sha256` | SHA-256 of canonical, ordered projected records; differs between shapes |
| `records` | Deterministically ordered flat rows or nested documents |

The `relational` shape adds `record_id` and `model_version` to the original
Gold fields, while preserving source commit/hash columns. It models the row
and natural keys suitable for a future SQL upsert, without issuing SQL.

The `document` shape uses `_id`, `schema_version`, `dataset_id`, `table`, an
explicit `vintage` object and the original Gold fields under `data`. It
models the versioned document record consumed by the MongoDB-compatible adapter.
Other document stores require separately implemented and tested adapters.

Both shapes preserve integers and finite floats as JSON numbers, missing
metrics and suppressed pay as **JSON null**, and dates as ISO `YYYY-MM-DD`
strings. In particular, missing pay is never replaced with zero; neither is
a missing year-on-year percentage interpolated. Record order is stable by
each table's exact business grain, not the physical order in Parquet.

## Integrity and limits

- `CuratedCatalog` first discovers an exact successful receipt and verifies
  **all three Silver/Gold artifacts** against their hashes, column schema,
  row counts, lineage pins and Silver missing-pay totals.
- The selected Gold table is read using a parameterized Parquet path and a
  fixed, internal ordering expression; CLI strings never become SQL names.
  Every row is rechecked against the v1 field types, non-nullable keys and
  expected provenance; geography-year reported/missing area counts must
  reconcile with their total.
- Each projected ID must be unique. The selected artifact is rehashed after
  reading to detect a concurrent change; all planned row counts must match
  the signed-off local curation receipt. Local receipts are integrity records,
  **not cryptographic signatures or proof of trusted external provenance**.
- `--max-rows` bounds the in-memory preview (1–100000, default 100000), and
  an over-budget artifact fails before the data batch is fetched. This is
  deliberately not a streaming bulk-load tool.
- Output goes to stdout. No external connections, credentials, schema DDL,
  database writes, notifications, scheduling, release-pointer changes or
  object-store mutations are performed. Operators can redirect JSON to a
  file explicitly, but doing so is outside the command's side effects.

Exit status is `0` for a verified, bounded plan, or `2` for invalid pins,
table/shape, row limits, corrupted receipts/artifacts, duplicate keys,
unexpected scalar types or an uncurated vintage. There is no fallback to
an unpinned or active version when a pin is invalid.

## Tests

```bash
cd python
poetry run pytest tests/test_ons_pay_publish_plan.py -q
poetry run ruff check src/ tests/
poetry run ruff format --check src/ tests/
poetry run mypy src/
```

## Read-after-write sink reconciliation

The provider-independent module
`data_platform_lab.serving.publish_reconcile` adds **read-only checks**
that verify an entire exact-vintage population after optional publication.
It does not rely on the publisher's success receipt as evidence of stored
content. Each function accepts an existing, caller-owned database handle;
no connection, credential, table, index or external write is created.

```python
from data_platform_lab.serving.publish_reconcile import (
    reconcile_mongodb,
    reconcile_postgres,
)

# After explicitly publishing a relational plan using publish_postgres:
sql_report = reconcile_postgres(relational_plan, open_postgres_connection)
if not sql_report.passed:
    raise RuntimeError(sql_report.to_dict())

# Or, after explicitly publishing a document plan using publish_mongodb:
mongo_report = reconcile_mongodb(document_plan, open_mongo_collection)
if not mongo_report.passed:
    raise RuntimeError(mongo_report.to_dict())
```

These names represent **already-created** plans and open connections; the
examples intentionally do not initiate a second publication or contain
credentials. `reconcile_postgres` reads a fixed, parameterized SELECT on
`model_version`, `registry_commit` and `source_sha256`, against one
whitelisted table. `reconcile_mongodb` filters the three corresponding
`vintage.*` fields and uses a bounded cursor. Neither checks just the
expected IDs: both inspect the complete selected vintage, allowing an extra
row or document to be detected.

The `ReconciliationReport` fields are:

| Field | Interpretation |
| --- | --- |
| `sink`, `table`, `vintage` | Target type and full source pins |
| `passed` | True only if counts, identities, fields and sink fingerprints all agree |
| `expected_count` / `observed_count` | Exact row/document counts for the selected vintage |
| `source_plan_sha256` | Original, source-grain-ordered `PublishPlan.records_sha256` |
| `expected_sink_sha256` / `observed_sink_sha256` | Canonical record-ID-ordered hashes using sink-normalized types |
| `missing_ids` / `unexpected_ids` | Stable record IDs present on only one side |
| `changed_fields` | Per-ID field paths that differ, without source or sink values |

For SQL, PostgreSQL `DATE` values normalize to ISO dates; permitted
`DOUBLE PRECISION` storage normalizes safely representable integer-valued
Gold measures to floats. Other type differences are reported as drift.
MongoDB documents retain the strict source JSON scalar types and nesting.
The sink hashes are calculated in **record-ID order**, independent of
physical row order, and may differ from the source-plan hash even when
the data match. Comparisons are exact; suppressed or missing measurements
remain `null`, never zero.

The contract fails closed on invalid source plans, unreadable sources,
unsafe database values, invalid/duplicate stored IDs, malformed SQL rows
and over-budget vintages (more than 100000 observed rows). A read error
raises `ReconciliationError`; ordinary missing, extra or changed records
return a structured `passed=False` report.

### Consistency and operational boundaries

- A mismatched lineage field causes the record to disappear from the exact
  vintage filter and therefore appear as a **missing ID**. Other vintages
  are deliberately outside this comparison.
- PostgreSQL executes a single bounded SELECT; the caller should use a
  consistent snapshot if concurrent writers may change the table.
  MongoDB uses a bounded cursor; prevent concurrent modifications or provide
  an appropriate external session/transaction wrapper for a consistent
  snapshot. Read concern alone does not make publication plus reconciliation
  atomic. The adapter issues no transaction-control commands; an SQL driver
  may implicitly open a read transaction, whose lifecycle the caller owns.
- For large sinks, indexes on the full vintage pins would avoid scans.
  Index creation and schema permissions are intentionally operator-owned.
- Results are a validation report, **not** a durable audit ledger, a
  digital signature, or evidence that an untrusted external data publisher
  is authentic. They do not authorize a follow-up write or automated repair.

```bash
cd python
poetry run pytest tests/test_ons_pay_publish_reconcile.py -q
poetry run ruff check src/ tests/
poetry run mypy src/
```

The real PostgreSQL integration workflow additionally reconciles both
Gold tables after publication, intentionally modifies one stored value
in an uncommitted test transaction, verifies that drift is detected, then
rolls it back and verifies recovery. MongoDB has both offline fake-collection
tests and the disposable PyMongo integration suite above; no hosted
document-store account is required.

### Explicit publication acceptance gate

`data_platform_lab.serving.publish_gate` provides an **opt-in, fail-closed
acceptance boundary** after a publisher returns a `PublishReceipt` and a
read-back produces a `ReconciliationReport`. A successful write receipt alone,
or even an unrelated passing reconciliation, is not sufficient. Acceptance
requires all of these to agree:

1. The full source plan is still valid for the receipt's sink shape.
2. Sink, table, model version, registry commit and source SHA-256 match across
   the plan, receipt and read-back report.
3. The applied, expected and observed counts are all the complete plan count;
   the receipt's canonical plan hash and the report's source hash match it.
4. The read-back passed with no missing, unexpected or changed fields. Both
   sink hashes must match an **independently recomputed expected sink hash**
   using PostgreSQL's normalized SQL values or MongoDB's document semantics.

For explicit, separate steps:

```python
from data_platform_lab.serving.publish_gate import accept_publication
from data_platform_lab.serving.publish_reconcile import reconcile_postgres
from data_platform_lab.serving.publish_sinks import publish_postgres

# plan is the existing verified relational PublishPlan.
# connection is caller-owned and already connected (autocommit=False).
receipt = publish_postgres(plan, connection)
report = reconcile_postgres(plan, connection)
accepted = accept_publication(plan, receipt, report)
print(accepted.to_dict())
```

Or use a convenience wrapper that writes, reads back and returns **only** an
`AcceptedPublication` on success:

```python
from data_platform_lab.serving.publish_gate import (
    publish_and_accept_mongodb,
    publish_and_accept_postgres,
)

# Both handles are injected; a single psycopg connection can serve both roles.
accepted_sql = publish_and_accept_postgres(
    relational_plan, writer=postgres_connection, reader=postgres_connection
)

# One PyMongo collection can also serve as both writer and reader.
accepted_docs = publish_and_accept_mongodb(
    document_plan, writer=mongo_collection, reader=mongo_collection
)
```

The acceptance evidence has status `accepted`, sink/table, complete vintage,
accepted count, source-plan fingerprint and verified sink snapshot fingerprint.
No `rejected` record is emitted by the gate: invalid evidence raises
`PublicationAcceptanceError`; a read failure raises `ReconciliationError`.
Neither path silently repairs drift or switches to an unpinned vintage.

**Important:** PostgreSQL publishing commits *before* the read-back; MongoDB
replacements can already be partially visible. A failed gate does **not**
undo those writes or imply atomic visibility. No active-release pointer,
audit ledger, external notification or downstream publication is advanced.
The caller controls snapshot isolation and trusted database handles. Evidence
is not a digital signature and only establishes agreement at the checked
snapshot; concurrent changes can invalidate it afterward.

```bash
cd python
poetry run pytest tests/test_ons_pay_publish_gate.py -q
poetry run pytest tests/test_ons_pay_publish_postgres_live.py -q
```

Offline fixtures build **real ONS Gold Parquet outputs**, compare both
representations and their stable IDs, check null/suppression preservation,
verify deterministic record fingerprints, and reject corrupted artifacts,
schema drift, duplicate grains, invalid inputs and attempts to exceed the
row budget.

## Explicit opt-in publishing adapters

The Python module
`data_platform_lab.serving.publish_sinks` can **apply** an existing plan
to either PostgreSQL (including providers based on PostgreSQL) or a
MongoDB-compatible collection. The operator CLI above uses these adapters
only with `--apply`. Importing the module opens no connections; writes occur only when
the caller invokes `publish_postgres` or `publish_mongodb` with an
already-open, caller-owned connection/collection.

Both adapters revalidate the complete in-memory plan **before any writes**:
schema version and dataset identity, exact source and registry pins, shape
and Gold column contracts, typed nullable metrics, ISO dates, IDs based on
full vintage and natural grain, duplicate IDs, row counts, and the canonical
record fingerprint. They deep-copy the verified records before I/O, so a
caller mutating the preview during a write does not change the applied batch.
The plan fingerprint detects local alteration; it is **not a digital
signature**. The read-only planning step must still verify the actual local
curation receipt and Parquet inputs.

### PostgreSQL

`postgres_schema_sql(table)` emits the fixed v1 DDL for
`ons_pay_geography_year` and `ons_pay_local_authority_yoy`. Each table has
a primary key on the deterministic `record_id`, explicit SQL types, and
nullability matching the Gold contract. The geography table additionally
checks that area counts reconcile. `postgres_upsert_sql(table)` emits
parameterized `%s` placeholders and an `ON CONFLICT (record_id)` upsert.
No caller-controlled SQL identifier is interpolated.

```python
import os
from pathlib import Path

import psycopg

from data_platform_lab.serving.catalog import VintageKey
from data_platform_lab.serving.publish_plan import plan_ons_pay_publishing
from data_platform_lab.serving.publish_sinks import publish_postgres

vintage = VintageKey(
    model_version=1,
    registry_commit=os.environ["ONS_REGISTRY_COMMIT"],
    source_sha256=os.environ["ONS_SOURCE_SHA256"],
)
plan = plan_ons_pay_publishing(
    data_root=Path("../data"),
    vintage=vintage,
    table="local_authority_yoy",
    shape="relational",
)
# The operator explicitly opens the connection; the adapter performs the write.
with psycopg.connect(os.environ["DATABASE_URL"], autocommit=False) as connection:
    receipt = publish_postgres(plan, connection, batch_size=500)
```

The connection must have `autocommit=False`. The adapter creates the fixed
table if absent, upserts in bounded batches, and commits once. On a statement or commit error
it attempts rollback and raises `PublishSinkError`, never a success receipt.
A lost commit acknowledgment leaves an uncertain commit outcome even when the
rollback call succeeds; verify the target and explicitly replay the pinned plan.
It does not close a caller-owned connection. Reapplying the exact same plan
is idempotent; distinct pinned vintages receive distinct IDs. A live local
PostgreSQL smoke test is opt-in and runs in the PostgreSQL integration CI job.

### MongoDB-compatible documents

```python
import os
from pathlib import Path

from pymongo import MongoClient

from data_platform_lab.serving.catalog import VintageKey
from data_platform_lab.serving.publish_plan import plan_ons_pay_publishing
from data_platform_lab.serving.publish_sinks import publish_mongodb

plan = plan_ons_pay_publishing(
    data_root=Path("../data"),
    vintage=VintageKey(
        model_version=1,
        registry_commit=os.environ["ONS_REGISTRY_COMMIT"],
        source_sha256=os.environ["ONS_SOURCE_SHA256"],
    ),
    table="local_authority_yoy",
    shape="document",
)
# PyMongo is an optional driver installed by the calling application.
with MongoClient(os.environ["MONGODB_URI"], retryReads=False, retryWrites=False) as client:
    receipt = publish_mongodb(plan, client["data_platform_lab"]["ons_pay_local_authority_yoy"])
```

The adapter calls `replace_one({"_id": stable_id}, document, upsert=True)`
and requires an acknowledged result for every record. It never performs a
delete or changes unrelated vintages. **The batch is not atomic** without
an externally managed MongoDB transaction: if a later replacement fails,
earlier records can already be visible. The error explicitly instructs
retrying the exact same pinned plan. Stable IDs and whole-document
replacement make a replay idempotent, including after partial completion.
Atomic batch visibility and tenant authorization remain future production-hardening
work; this is a controlled DE exercise. The operator CLI can now persist local
publication outcomes, but those manifests do not make document batches atomic.

PyMongo is **not a required dependency** of the core project: select the
`mongodb` extra if choosing that backend. No AWS, Supabase, Neon, Atlas or
other hosted accounts are needed. CI tests the real driver against the
version-pinned disposable MongoDB service described above; it does not certify
other MongoDB-compatible products.

### Safety and verification

- The operation is restricted to the two fixed ONS Gold table contracts;
  arbitrary SQL/table/collection names are not accepted.
- PostgreSQL uses one transaction and parameterized upserts; document
  replacement uses acknowledged, stable-key operations with replay semantics.
- Neither adapter selects `latest`, trusts a mismatched shape, truncates a
  table/collection, deletes older vintages, creates external connections,
  or silently switches to another destination.
- A successful `PublishReceipt` reports the requested sink, table, exact
  vintage, attempted record count and content hash. It is not a substitute
  for read-after-write verification or an audit ledger.

```bash
cd python
poetry run pytest tests/test_ons_pay_publish_sinks.py -q
poetry run ruff check src/ tests/
poetry run mypy src/
```
