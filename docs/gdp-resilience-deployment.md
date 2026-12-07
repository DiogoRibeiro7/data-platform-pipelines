> Copied from data-platform-lab at 41d96ff (docs/gdp-resilience-deployment.md).

# Deploy the verified GDP resilience pipeline

All four research repositories have completed their implementation and
registry integration. The [platform consumer records](https://github.com/DiogoRibeiro7/data/tree/5d100039fb27f0aa8a21a7366d21bc02a9f5601e/consumers/data-platform-lab)
were merged in registry PR #317; the [platform reader PR #119](https://github.com/DiogoRibeiro7/data-platform-lab/pull/119)
and all nine integration workflows passed. The local CI proof loaded 53
canonical objects (8,518,600 bytes), six Silver tables (331,134 cells),
and four Gold tables (34,865 rows). The hosted R2 and Neon deployment has
not been attested. Do not equate this local proof with a hosted release.

The deployment command composes the existing tested implementation, not a
second downloader or set of economic transformations. It runs only in the
operator's environment, with explicit commands and no production fallback.

## 1. Prepare the trusted handoffs and environment

Use the exact four source snapshots recorded in
[`configs/gdp-resilience-sources.json`](../configs/gdp-resilience-sources.json).
Generate the handoffs with both verification options using the
[ingestion runbook](gdp-resilience-ingestion.md#generate-the-trusted-handoffs).
Alternatively, retrieve the four reviewed handoffs from the successful
PR #119 integration run
artifact `gdp-resilience-bronze-evidence` (its evidence is kept in the operator's private cutover ledger), retaining its checksum and
provenance. Do not change their bytes or generate handoffs from a newer
source vintage.

Keep a private native Linux/WSL2 work directory outside Git, including the
handoffs, receipts and curated files. Install the locked runtime from the
platform's Python directory:

```bash
poetry sync --extras serving

work="$HOME/dpl-gdp-resilience"
common=(
  --sources ../configs/gdp-resilience-sources.json
  --handoff-dir "$work/handoffs"
  --work-root "$work"
)
```

Set the bucket-scoped credentials in the Linux process using the
[private R2 configuration](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/cloudflare-r2.md). Never commit or print secrets.
Confirm the bucket is private and the endpoint belongs to the intended
account; the command checks the HTTPS account endpoint format but cannot
attest account ownership or bucket visibility. It does not create buckets.
Use the same account endpoint as the existing platform, including the
jurisdiction suffix if applicable.

```bash
storage=(
  --backend r2
  --r2-bucket "$DPL_S3_BUCKET"
  --r2-endpoint "$DPL_S3_ENDPOINT_URL"
)

# Metadata-only: no connection, credential reads or writes.
poetry run data-platform-lab gdp-resilience-deploy plan "${common[@]}" "${storage[@]}"

# Explicit R2 write and local curation stage; no database connection.
poetry run data-platform-lab gdp-resilience-deploy prepare "${common[@]}" "${storage[@]}"
```

Preparation uses the fixed private `research/raw` prefix. It ingests the
exact 53 canonical files, repeats ingestion to prove all objects are reused,
rechecks every Bronze object, materializes six typed Silver and four Gold
Parquet tables, and verifies all four Gold files. Existing byte-identical
objects/files are reused; mismatched content fails instead of being repaired.
A preparation can leave valid earlier objects and receipts after an error.
Rerun the explicit preparation after diagnosing the cause. No R2 deletion
or automatic database write is performed.

The JSON output gives `prepared_path`, `vintage_sha256`, exact Silver and
Gold receipt names, and table checksums. Retain the full workspace,
including all receipt files. Select those values explicitly; never choose
the most recently modified file or an implicit latest vintage.

## 2. Review and initialize the Neon development target

Use your existing Neon project. Verify the **development branch** in the
Neon console, its expiry/retention policy, the exact direct endpoint and
database. Do not use a production endpoint even if it matches the hostname
format. The `neon-dev-*` label is not proof of branch identity.

Create or reuse the existing separately configured reader/writer groups and
dedicated operational logins described in the
[PostgreSQL publisher guide](gdp-resilience-postgres.md). Provisioning roles,
branches and credentials is an explicit administrative operation outside
this command. Use the existing schema owner only for the separate
initialization step.

Supply the three private process variables
`DPL_GDP_POSTGRES_ADMIN_DSN`, `DPL_GDP_POSTGRES_WRITER_DSN`,
`DPL_GDP_POSTGRES_READER_DSN` with distinct operational logins. Use direct
connection strings specifying the exact host, port 5432, database, user
and `sslmode=verify-full` with a trusted CA configuration. A typical Neon
URI that omits its default port must explicitly include `:5432`.
On libpq versions supporting it, `sslrootcert=system` can select the system
trust store; otherwise configure the trusted CA privately. Do not use a
pooled endpoint, service routing override, hostaddr or ambient
`DATABASE_URL` fallback. The DSN values remain private.

```bash
# Set GDP_DEV_HOST and GDP_DEV_DATABASE from the reviewed development target.
target=(
  --target-id neon-dev-gdp
  --db-host "$GDP_DEV_HOST"
  --db-name "$GDP_DEV_DATABASE"
)

# Only after review: initialize the dedicated GDP schema transactionally.
poetry run data-platform-lab gdp-resilience-deploy init-schema "${target[@]}"
```

The initializer does not modify the existing ONS schema and refuses
incompatible GDP schema drift. It never creates or deletes a Neon branch.

## 3. Preview, publish and verify

Set PREPARED and VINTAGE to the exact values returned by preparation.
The receipt must be in the explicit workspace's manifests directory.

```bash
selection=(--prepared-receipt "$PREPARED" --vintage-sha256 "$VINTAGE")

# No database connection: recheck the selected Gold files and fingerprints.
poetry run data-platform-lab gdp-resilience-deploy preview \
  "${common[@]}" "${selection[@]}"

# Explicit database write: all four tables and the acceptance ledger in one transaction.
poetry run data-platform-lab gdp-resilience-deploy publish \
  "${common[@]}" "${selection[@]}" "${target[@]}"

# Independent read-only reconciliation; never repairs missing/drifted data.
poetry run data-platform-lab gdp-resilience-deploy verify \
  "${common[@]}" "${selection[@]}" "${target[@]}"
```

Before publication, the wrapper checks the exact endpoint and database
against dedicated DSNs, verifies reader readiness and effective writer
privileges, and validates all four local Gold fingerprints. The existing
publisher atomically writes the ledger and typed tables, compares every
row and commits. An accepted matching vintage is reused without updates.
The wrapper saves a publication receipt, then independently reconciles all
four tables via the least-privilege reader and saves a verification receipt.
Verify-only operations use no writer/admin DSN; they write only local
verification evidence. A failed independent read after a committed
publication does not imply rollback. Inspect the private receipts and
verify the exact vintage before retrying uncertain outcomes.

Only after independent verification succeeds, use the
[read-only Python/R reader runbook](gdp-resilience-reader.md). Its Silver
and Gold receipt paths come from the selected preparation record; their
roots are `$work/silver` and `$work/gold`. The API remains loopback-only.

The integration workflow exercises this orchestration against actual
canonical source objects and a fresh disposable local PostgreSQL database,
including first publication, immutable replay and independent verification.
The R2 constructor is tested without hosted credentials. No CI workflow
contacts your live R2 bucket or Neon project. Hosted execution remains an
operator action with private credentials; no production deployment is
authorized by this runbook.

For a separately reviewed production promotion of already prepared artifacts,
use the [Neon production workflow](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/neon-production-promotion.md).
