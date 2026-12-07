> Copied from data-platform-lab at 41d96ff (docs/gdp-resilience-reader.md).

# Read-only GDP resilience research access

The [PostgreSQL publication layer](gdp-resilience-postgres.md) accepts all four
Gold tables in one transaction. PR #114 passed all nine CI workflows,
including the full disposable database publication proof (its evidence is kept in the operator's private cutover ledger).
The research reader exposes accepted rows to independent Python and R processes.
It does not publish, migrate, repair or discover an implicit latest vintage.

## Start the reader

Retain the independently selected source inventory, four trusted handoffs,
successful Silver and Gold receipts and exact Gold Parquet artifacts used for
publication. The reader validates these artifacts and their content fingerprints
once at startup. Choose the same explicit target and full vintage SHA-256 used
by the publisher. For Neon, use the direct development-branch connection
with a dedicated member of `dpl_curated_reader`, not an administrator or writer.
A private libpq service can provide the DSN without placing secrets on the command
line or in a repository.

From the platform Python directory:

```bash
poetry install --extras serving
export DPL_GDP_POSTGRES_READER_DSN='service=gdp-neon-reader'

poetry run data-platform-lab gdp-resilience-serve \
  --target-id neon-dev-gdp \
  --vintage-sha256 FULL_GOLD_VINTAGE_SHA256 \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --silver-receipt ../data/manifests/gdp_resilience_silver_RUN_ID.json \
  --gold-receipt ../data/manifests/gdp_resilience_gold_RUN_ID.json \
  --port 8001
```

Replace the placeholder pins and paths with the actual retained evidence.
Use `--silver-root` and `--gold-root` for explicitly relocated artifacts.
There is no writer/admin DSN fallback. The server binds to 127.0.0.1 only,
ignores forwarding headers and runs in the foreground. Stop it with Ctrl+C;
repeating the command after a restart performs no database writes. The port
can be changed if the ONS API or another service already uses it.

No HTTP authentication or multi-user authorization is included. Do not expose
this server through a public interface, reverse proxy, tunnel or shared machine.
The target label is operator intent, not authentication of a Neon branch.

## Research API

| Route | Selection |
| --- | --- |
| GET /health | Process liveness only |
| GET /v1/gdp-resilience/vintages | Zero or one explicitly configured accepted vintage; verifies all four tables |
| GET /v1/gdp-resilience/tables/country_economy_year | Exact vintage, optional country_iso3 and year range |
| GET /v1/gdp-resilience/tables/country_wealth_year | Exact vintage, optional country_iso3 and year range |
| GET /v1/gdp-resilience/tables/eurostat_sector_year | Exact vintage, optional geo, level, sector and year range |
| GET /v1/gdp-resilience/tables/eurostat_concentration_year | Exact vintage, optional geo, level and year range |
| GET /openapi.json | Machine-readable routes and query parameters |

Every table request requires `vintage_sha256` (64 lowercase hexadecimal
characters). Optional `start_year` and `end_year` are inclusive (1995–2025);
the wealth table ends in 2020. Page size is 1–100 (default 100), offset
0–100000. Natural key order is fixed, and empty results remain empty.
Units, values, missing observations, flags and lineage are unchanged from
the Gold contract. There is no arbitrary SQL endpoint.

Every data operation opens a dedicated reader connection in a repeatable-read,
read-only transaction, validates the effective login privileges and schema,
and matches the accepted ledger to the trusted local Gold identity. It reads
and checks every row of the selected table against that baseline, including
rows outside the requested page. Only the reconciled database snapshot is
filtered and paginated. Discovery verifies all four tables. No read is served
from an unverified cache. Every transaction is rolled back and closed.

Pages contain the exact acceptance metadata (target, vintage, model, input
and SQL hashes, attribution, all four table fingerprints, original accepted
receipt hash and timestamp), table name, filtered total, limit, offset and rows.
Matching regenerated receipts may have different run IDs and receipt hashes;
the original accepted receipt hash remains in the ledger. Local evidence is
validated once when the process starts; restart to revalidate local artifact
files. Privileged database administrators and the local host remain trusted.

A malformed selection returns 422; a missing/unconfigured vintage returns
404 for a page; drift, schema, credential or connection errors return 503
without revealing connection strings or record values. Discovery of an
unpublished configured vintage returns an empty list. The bounded full-table
reconciliation intentionally favors correctness over low-latency serving.

## Independent clients

The [Python reader](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/scripts/gdp_reader.py) requires only the standard
library. It checks exact acceptance fingerprints, page identity, natural keys,
finite values and the requested filters. From the repository root:

```bash
python scripts/gdp_reader.py
python scripts/gdp_reader.py --target-id neon-dev-gdp \
  --vintage-sha256 FULL_GOLD_VINTAGE_SHA256 \
  --table country_economy_year --country-iso3 PRT \
  --start-year 2000 --end-year 2024
```

Use `discover()` and `read_page()` from Python to obtain typed pages in a
notebook, retaining `page.vintage.identity` alongside the data.
A DataFrame conversion is an explicit client operation, not a server-side
coercion.

The [R reader](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/scripts/gdp_reader.R) uses `curl` and `jsonlite`.
Install those packages in the R environment separately. No DB credentials or
platform package are needed.

```r
source("scripts/gdp_reader.R")
vintages <- gdp_discover()
# Explicitly select a returned identity by its full hash and target.
selected <- Filter(function(v) {
  v$vintage_sha256 == "FULL_GOLD_VINTAGE_SHA256" &&
    v$target_id == "neon-dev-gdp"
}, vintages)
stopifnot(length(selected) == 1L)
page <- gdp_read_page(
  "http://127.0.0.1:8001", selected[[1]], "eurostat_sector_year",
  filters = list(geo = "PT", level = "a10", sector = "C", start_year = 2000L),
  limit = 100L
)
# page$rows retains explicit JSON nulls; page$vintage retains provenance.
```

Both clients use the local numeric loopback URL, disable ambient proxies and
redirects, and bound response sizes and network waits. The integration workflow
tests Python in an isolated process and R via Rscript against the live
disposable PostgreSQL-backed API, and confirms that queries outside an altered
row still reject that table's drift. Hosted R2 loading and actual Neon
development publication remain explicit operator tasks. No cloud writes
are performed by the reader or its tests.
