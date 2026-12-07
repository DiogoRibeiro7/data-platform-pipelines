> Copied from data-platform-lab at 41d96ff (docs/gdp-resilience-silver.md).

# GDP resilience Silver observations

> This repository installs the same command names under `data-platform-pipelines`; of those on this page: `gdp-resilience-ingest`, `gdp-resilience-silver`.

The [Bronze ingestion batch](gdp-resilience-ingestion.md) loads 53 pinned canonical
objects. Its merged implementation passed all nine CI workflows; the run
(its evidence is kept in the operator's private cutover ledger)
verified 8,518,600 bytes and zero downloads or writes on replay.

Silver v1 normalizes only the GDP and wealth panels and the four Eurostat
national-accounts cubes. It retains all 53 Bronze files and re-verifies their
bytes before materializing any Silver output. The other eight Eurostat
objects (energy, time-use, consumption prices, population and other related
measures) remain available in Bronze; they are not silently interpreted as
national accounts.

## Table contracts

| Table | Grain within an immutable dataset/registry/handoff vintage |
| --- | --- |
| wdi_observations | indicator, country_iso3, year |
| cwon_observations | indicator, country_iso3, year |
| nama_10_a10 | frequency, unit_code, na_item, nace_r2, geo, year |
| nama_10_a10_e | same six source dimensions |
| nama_10_a64 | same six source dimensions |
| nama_10_a64_e | same six source dimensions |

The World Bank tables include the full acquisition grid, not just returned
records. WDI has 8,184 cells (8,116 observed, 68 explicit nulls, zero absent).
CWON has 6,006 cells (5,821 observed, three explicit nulls, 182 absent).
The model retains the source indicator, its published label, a versioned
unit code, the original unit string, observation status and decimal field.
The unit codes identify current USD, current international dollars at PPP,
constant 2015 USD, people, percentages of GDP and real chained 2019 USD per
capita as distinct quantities. The approved CWON indicator labels define its
unit; older notes in raw metadata are not overwritten or reinterpreted.
Bulgaria's unusual 1996 wealth baseline remains exactly as received.

Eurostat retains the complete Cartesian cube declared by each JSON-stat
response, including original geographic aggregates, industry classifications,
national-accounts measures, units and status flags. The six-dimensional key
is not collapsed to a single country/year series. An absent coordinate can
represent a structurally inapplicable unit/measure combination, not merely an
unreported observation. No missing value is imputed or converted to zero;
no chain-linked values or nested industry categories are summed.

The `presence` column is `observed`, `explicit_null` or `absent`. A status
flag without a reported value stays attached to its absent/null coordinate.
Each row retains dataset ID, registry commit, source path, source SHA-256
and zero-based source position (World Bank page row or Eurostat flat cube
index). An absent World Bank cell has no source row: its lineage points to
the acquisition manifest and its source position is null. Numeric
observations are DOUBLE, years and source decimals INTEGER, and source
positions BIGINT. The exact raw decimal representation is retained in Bronze.
There is no cross-provider geography mapping, aggregation or welfare metric
in this layer.

## Run locally

First run Bronze and keep its JSON summary, handoffs and receipt files.
From the platform's Python directory:

```bash
poetry install --extras analytics
poetry run data-platform-lab gdp-resilience-ingest \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --apply > ../data/manifests/gdp-resilience-bronze.json

# Preview validates all receipts and handoffs, without accessing storage.
poetry run data-platform-lab gdp-resilience-silver \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --bronze-summary ../data/manifests/gdp-resilience-bronze.json \
  --receipt-dir ../data/manifests

# Explicit curation. Repeat to verify and reuse immutable outputs.
poetry run data-platform-lab gdp-resilience-silver \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --bronze-summary ../data/manifests/gdp-resilience-bronze.json \
  --receipt-dir ../data/manifests --apply
```

For a private R2 Bronze store, supply the existing R2 environment variables
and the exact same `--backend s3 --region auto --key-prefix research/raw`
selection as Bronze. Silver only reads that store and writes local Parquet.
It never calls the World Bank or Eurostat, updates an upstream snapshot or
publishes SQL. Receipt directories remain local. See [R2 setup](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/cloudflare-r2.md).

Outputs live under
`data/silver/gdp-resilience/v1/<dataset>/<registry-commit>/<handoff-sha256>/`.
A successful execution writes a receipt in `data/manifests` with all four
Bronze receipt hashes, source attribution and output hashes and row counts.
A trusted summary's absolute receipt paths are not followed; the operator
selects a receipt directory, and exact run IDs determine its filenames.

The model verifies all objects, validates typed rows and unique keys,
checks complete Parquet round-trip row equality, and stages all six tables
before checking existing destinations. Identical replay reuses existing files
without rewriting them. Any different bytes under an existing model/vintage
key fail closed. Use the locked DuckDB environment; an intentional change
to output semantics requires a new model version. One controlled writer per
destination is assumed; a filesystem batch is not a distributed transaction.

## Acceptance and next layers

CI generates the same four trusted handoffs, verifies Bronze ingestion and
replay, and then tests the Silver model against the actual pinned inputs.
It checks both World Bank coverage counts, every Eurostat value/status
position, the published manufacturing-share comparison and output replay.
The workflow exports Parquet and separate operational evidence for review;
no hosted R2 or Neon writes are performed. Gold research views, publication
acceptance, read-only Neon serving and the four platform consumer records
remain separate tasks.
