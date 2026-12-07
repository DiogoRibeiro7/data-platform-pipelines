> Copied from data-platform-lab at 41d96ff (docs/neon-production-promotion.md).

# Promote verified research data to Neon production

> This repository installs the same command names under `data-platform-pipelines`; of those on this page: `neon-production`.

This opt-in path promotes the existing GDP resilience and ONS pay Gold
tables using the same schema contracts, publication gates and independent
readers as development. It does not refresh data, download from providers
or clone a development database. Retain the verified local Parquet files
and receipts from development, on a private native Linux/WSL2 filesystem.

## Select the production target

In the Neon console, review the project, the **production** branch, its
retention/backup policy, the exact direct endpoint and database. Do not
reuse a development endpoint or a transaction pooler. The command checks
the explicit hostname/database against every DSN and requires TLS
`sslmode=verify-full`; it cannot independently attest that a hostname
belongs to the production branch. The operator must make that selection
from the control plane, independently of the connection string.

Supply private connection settings in the process environment:

- `DPL_PRODUCTION_ADMIN_DSN`: schema owner, used only for initialization.
- `DPL_PRODUCTION_WRITER_DSN`: dedicated non-elevated writer.
- `DPL_PRODUCTION_READER_DSN`: dedicated least-privilege reader.

Use direct DSNs with explicit port 5432, database, host, user and
`sslmode=verify-full`, and the appropriate trusted root CA. Do not put
secrets in Git, command arguments, workflow logs or this document. The
production command never falls back to a development or ambient
`DATABASE_URL`. Existing development commands retain their default
production prohibition.

From the platform Python directory, install the locked serving extra:

```bash
poetry sync --extras serving
target=(--db-host "$PROD_HOST" --db-name "$PROD_DATABASE")
confirm=(--confirm-host "$PROD_HOST")

# No connections, credential reads or writes.
poetry run data-platform-lab neon-production plan "${target[@]}"

# Explicit administrative action; do not run on an unreviewed host.
poetry run data-platform-lab neon-production init-schema "${target[@]}" "${confirm[@]}"
```

Initialization applies the existing numbered ONS migrations first and
then initializes the GDP schema with its existing fingerprint. These are
two separately committed, additive operations; failure of the second
does not roll back the first. Neither branch reset nor data deletion is
performed. Bootstrap or review the dedicated logins as described in
[persistent PostgreSQL datasets](persistent-postgres-datasets.md) and
[GDP publication](gdp-resilience-postgres.md). Do not grant the reader
writer or owner privileges.

```bash
poetry run data-platform-lab neon-production status "${target[@]}"
```

Status uses the production reader, checks both schema contracts and reports
relation counts. It does not establish that any vintage is accepted.

## Publish the verified GDP vintage

Keep the exact preparation receipt, source configuration, handoffs,
Silver/Gold receipts and files from
[GDP deployment](gdp-resilience-deployment.md). Do not prepare again
merely to publish already verified local artifacts.

```bash
gdp=(
  --sources ../configs/gdp-resilience-sources.json
  --handoff-dir "$GDP_WORK/handoffs"
  --work-root "$GDP_WORK"
  --prepared-receipt "$GDP_PREPARED"
  --vintage-sha256 "$GDP_VINTAGE"
)
poetry run data-platform-lab neon-production preview-gdp "${target[@]}" "${gdp[@]}"
poetry run data-platform-lab neon-production publish-gdp \
  "${target[@]}" "${confirm[@]}" "${gdp[@]}"
poetry run data-platform-lab neon-production verify-gdp "${target[@]}" "${gdp[@]}"
```

The existing publisher atomically registers the vintage and all four Gold
tables; it reuses an exact accepted vintage and refuses drift. Publication
is followed by a separate reader reconciliation of every row. The immutable
production ledger uses the explicit `neon-prod-gdp` target label.

## Publish the verified ONS vintage

Use the existing curated workspace, including its successful curation
receipt, and exact independent source pins. Keep the approved local files
rather than running the ingestion workflow on production.

```bash
ons=(
  --data-root "$ONS_CURATED_ROOT"
  --registry-commit "$ONS_REGISTRY_COMMIT"
  --source-sha256 "$ONS_SOURCE_SHA256"
)
poetry run data-platform-lab neon-production preview-ons "${target[@]}" "${ons[@]}"
poetry run data-platform-lab neon-production publish-ons \
  "${target[@]}" "${confirm[@]}" "${ons[@]}" --attempt-id "$ONS_ATTEMPT_UUID"
poetry run data-platform-lab neon-production verify-ons "${target[@]}" "${ons[@]}"
```

The UUID must be selected and retained by the operator. Both local plans
are validated before any database connection. The production writer must
pass the effective privilege checks; existing nonempty inconsistent
vintages are rejected instead of repaired with the upsert. Use one
controlled writer, with no concurrent maintenance or publication.
Each table retains its own transaction and immutable acceptance evidence.
Both accepted tables are reconciled and indexed together, then independently
verified in one read-only snapshot under the production reader identity.
There is no cross-table or cross-family distributed transaction. An
interrupted publication may have committed earlier valid tables; inspect
receipts and verify before retrying. Reuse an accepted identical attempt
or choose a new UUID only after investigating a failed attempt.

## Read and operate

For GDP, the existing loopback reader command accepts `--production`,
`--target-id neon-prod-gdp`, the reviewed `--db-host` and `--db-name`,
and the same explicit vintage evidence. For ONS, use the existing
[read-only reader](ons-pay-postgres-research.md) with
`--target-id neon-prod-ons` and the dedicated production reader DSN.
Keep the local baseline files and acceptance evidence accessible to the
reader. These APIs are not public internet services.

Generic Silver and bulk analytical Parquet remain in the
[shared R2 archive](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/generic-research-archive.md); this rollout does not
copy every raw or generic table into PostgreSQL. Do not treat successful
code tests or a merged pull request as production deployment. Retain
backup/restore policy, migration and verification receipts outside Git.
