> Copied from data-platform-lab at 41d96ff (docs/gdp-resilience-postgres.md).

# GDP Gold publication to PostgreSQL / Neon development

This layer consumes the four [Gold analytical tables](gdp-resilience-gold.md)
and their successful receipt. The source registry and local Parquet files
remain authoritative. The prior Gold integration run (its evidence is kept in the operator's private cutover ledger)
validated 34,865 rows and byte-identical replay.

## Versioned relational contract

The isolated schema `dpl_gdp_v1` has the four fixed typed tables
`country_economy_year` (1,023 rows), `country_wealth_year` (858),
`eurostat_sector_year` (31,248) and `eurostat_concentration_year` (1,736).
Their primary keys include the full Gold vintage SHA-256 followed by the
natural grain. Numeric measures use DOUBLE PRECISION, years INTEGER,
counts BIGINT, flags TEXT or BOOLEAN, and missing values SQL NULL.
No implicit latest-vintage selection or cross-vintage overwrites exist.

The `schema_contract` table pins the immutable v1 DDL/grants. Initialization
creates only a missing schema; an existing incompatible schema fails closed.
The existing ONS schema and migration history are unchanged. The existing
`dpl_curated_reader` and `dpl_curated_writer` groups must already exist
(from the separate [persistent service setup](persistent-postgres-datasets.md)).
The GDP writer has SELECT and INSERT on GDP data and the vintage ledger,
not UPDATE, DELETE or TRUNCATE. The reader has SELECT only. Use separate
operational logins, without owner or elevated memberships. The schema check
validates relation type, columns, primary keys, vintage foreign keys,
user-defined triggers and group privileges.

## Explicit development target

Use the existing Neon project and deliberately select its **development**
branch. Confirm the branch and direct/unpooled endpoint in the Neon console.
Use a dedicated local configuration outside Git for each connection:

- `DPL_GDP_POSTGRES_ADMIN_DSN`: schema owner/admin, only for initialization.
- `DPL_GDP_POSTGRES_WRITER_DSN`: member of the writer group.
- `DPL_GDP_POSTGRES_READER_DSN`: member of the reader group.

No fallback to DATABASE_URL, the ONS DSN, a production configuration,
or a generated .env file is permitted. Never commit or paste secrets.
A `neon-dev-*` or `local-*` target label records operator intent, not
cryptographic proof of the branch. Confirm the DSN belongs to that
isolated target before any write. The commands do not provision Neon
projects, branches, roles or credentials.

From the platform Python directory, install the analytics extra and retain
the exact successful Silver/Gold receipts and the trusted handoffs.

```bash
poetry install --extras analytics

# Select the existing development target; this is the only DDL operation.
poetry run data-platform-lab gdp-resilience-postgres init-schema \
  --target-id neon-dev-gdp

# Preview the exact vintage, no connection or database write.
poetry run data-platform-lab gdp-resilience-postgres preview \
  --target-id neon-dev-gdp \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --silver-receipt ../data/manifests/gdp_resilience_silver_RUN_ID.json \
  --gold-receipt ../data/manifests/gdp_resilience_gold_RUN_ID.json \
  --vintage-sha256 FULL_GOLD_VINTAGE_SHA256
```

Replace the placeholder receipt names and vintage with exact selected
identities. Replace `preview` with `apply` to publish all four tables,
then with `verify` to independently reconcile using the reader DSN.
Use `--silver-root` and `--gold-root` for explicitly selected relocated
artifact roots; the paths embedded in archived receipts are not followed.

## Transaction and acceptance semantics

Before connecting, publication validates all input identities, the exact
Silver receipt, Gold model SQL hashes, four Parquet hashes, explicit
schemas, finite values, vintage and complete natural keys. It reads all
rows into memory; this is a bounded research-data adapter, not general
bulk ingestion.

Apply starts a serializable transaction, takes a nonblocking transaction
advisory lock, and checks the schema contract. New vintages insert an
immutable ledger row and COPY all four typed tables in the same transaction.
The ledger records the selected target, six Silver identities, source
attribution, model hashes, output Parquet hashes and canonical typed-row
fingerprints. Full read-back compares every row and count with its local
source before commit. Any failure rolls back the ledger and all table
inserts. An existing accepted vintage must match the stable identity and
all stored rows; replay does not update or repair it. A new execution
receipt alone is not a new data vintage.

Verify uses a repeatable-read, read-only transaction and rolls back after
full reconciliation. It never creates or accepts a missing vintage.
An administrator's changes to persisted rows are detected; they are
not silently overwritten. A connection loss during commit has an uncertain
outcome: reconnect with the reader and verify the exact vintage before
retrying. The implementation assumes cooperating writers using the lock
and a trusted schema administrator. The group checks do not prove every
login's effective permissions or defend against privileged schema changes
after acceptance.

The command reports counts and SHA-256 values, not connection settings
or raw values. No hosted database write occurs in CI. The live test uses
a disposable loopback PostgreSQL service, separate writer/reader logins,
the actual four Gold tables, a deliberately failed final COPY, replay,
and altered-row detection. Hosted R2 loading and actual Neon execution
remain explicit operator tasks. Read-only research clients and central
platform consumer records are subsequent steps.
