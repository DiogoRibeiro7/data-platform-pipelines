> Copied from data-platform-lab at 41d96ff (docs/gdp-resilience-ingestion.md).

# GDP resilience research: shared raw-data ingestion

> This repository installs the same command names under `data-platform-pipelines`; of those on this page: `gdp-resilience-ingest`.

The article *GDP Is Not Economic Strength* uses the public
[research companion](https://github.com/DiogoRibeiro7/Medium-Blog/tree/98d0b6059e423654be9d43f731c54095ca2d4f0f/research/gdp-economic-resilience).
The research results and manuscript are not moved here. This platform
consumes the same immutable registry snapshots through the existing
[canonical ingestion contract](registry-handoff-ingestion.md).

## Approved inventory

| Registry dataset | Pinned registry commit | Objects |
| --- | --- | ---: |
| world-bank-wdi-gdp-resilience-2026-11-26 | ce3cc0995411c124534408e2086772275ee2c7c8 | 25 |
| world-bank-cwon-2024-gdp-resilience-2026-11-26 | ce3cc0995411c124534408e2086772275ee2c7c8 | 16 |
| eurostat-services-energy-time | 6911646f783bad0475e5942b1e043169e4e5cb02 | 7 |
| eurostat-services-relative-prices | 61f630990532bd6bcf6793621d6646d50be23d5c | 5 |

The [source inventory](../configs/gdp-resilience-sources.json) records all
53 canonical file paths, sizes and SHA-256 values (8,518,600 bytes),
copied from the immutable research consumer contracts. It includes the
complete approved Eurostat packages, not just the industry-account files
used by the article. The acquisition manifests are counted as canonical
objects, not economic observations. Do not fetch a fresh upstream vintage.

## Generate the trusted handoffs

Use the registry's Python 3.12+ CLI in a separate environment, with exact
Git checkouts for each revision. The following example assumes checkout
directories named `registry-world-bank`, `registry-a10` and `registry-a64`
under a trusted local directory outside the platform.

```bash
# From the platform root; use absolute paths for external checkouts.
mkdir -p data/manifests/gdp-resilience-handoffs
handoffs="$PWD/data/manifests/gdp-resilience-handoffs"
registry_root=/path/to/trusted/registry/checkouts

handoff() {
  local checkout="$1" slug="$2" commit="$3"
  data-registry --root "$checkout" handoff "$slug" \
    --commit "$commit" --verify-local --verify-checkout --json \
    > "$handoffs/$slug.json"
}
handoff "$registry_root/registry-world-bank" world-bank-wdi-gdp-resilience-2026-11-26 ce3cc0995411c124534408e2086772275ee2c7c8
handoff "$registry_root/registry-world-bank" world-bank-cwon-2024-gdp-resilience-2026-11-26 ce3cc0995411c124534408e2086772275ee2c7c8
handoff "$registry_root/registry-a10" eurostat-services-energy-time 6911646f783bad0475e5942b1e043169e4e5cb02
handoff "$registry_root/registry-a64" eurostat-services-relative-prices 61f630990532bd6bcf6793621d6646d50be23d5c
```

Handoffs are local artifacts, not committed source data. The verified
checkout flags describe the producer's verification; the consumer also
compares every declared object against the independently pinned inventory.

## Preview and load

```bash
cd python
poetry install

# No network, storage construction or writes.
poetry run data-platform-lab gdp-resilience-ingest \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs

# Explicit local load, then repeat for an idempotent replay.
poetry run data-platform-lab gdp-resilience-ingest \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --apply
```

The existing fetch engine downloads only missing objects, checks exact
content addresses, and reads back stored data. A fresh store publishes
53 objects. A replay verifies and reuses them without new source requests
or writes. Existing corrupt objects fail instead of being overwritten.
Each completed dataset has its own durable ingestion receipt. A failure
partway through the batch can leave earlier verified objects and receipts;
this is not a transaction spanning four datasets. Replay is explicit and
safe for one controlled writer.

## Private R2 destination

Use the existing [Cloudflare R2 configuration](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/cloudflare-r2.md) and
bucket-scoped credentials. Preview with `--backend s3` first. Only the
explicit `--apply` operation constructs the S3 adapter.

```bash
poetry run data-platform-lab gdp-resilience-ingest \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --backend s3 --region auto --key-prefix research/raw --apply
```

Supply the bucket and endpoint via the existing `DPL_S3_BUCKET` and
`DPL_S3_ENDPOINT_URL` variables (or explicit flags), and credentials
privately through the documented environment. No bucket creation,
public exposure, cloud writes in CI or database connection occurs.
Keep receipt files on the local filesystem.

## Acceptance and next layers

The dedicated workflow generates four handoffs from trusted registry
checkouts, verifies all 53 source objects, exercises actual local
ingestion and cached replay, and independently verifies stored bytes
against the registry's handoff verifier. It uploads operational evidence,
not raw payloads. Hosted R2 execution remains an operator action.

The next implementation is provider-aware Silver curation, keeping WDI
GDP/PPP/real-output units, CWON wealth reference prices, Eurostat flags
and absent versus explicit-null observations distinct. Do not treat
raw ingestion as an accepted curated dataset. Gold Parquet, DuckDB and
read-only Neon publication require their own schemas, reconciliation,
vintage acceptance, and tests. The research companion retains its original
reproduction path; it need not depend on a live database. Register the
platform's four consumer relationships in the source registry after
the actual implementation and successful validation are confirmed.
