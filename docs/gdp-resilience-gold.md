> Copied from data-platform-lab at 41d96ff (docs/gdp-resilience-gold.md).

# GDP resilience Gold analytical tables

> This repository installs the same command names under `data-platform-pipelines`; of those on this page: `gdp-resilience-gold`.

Gold v1 consumes the six [Silver observation tables](gdp-resilience-silver.md)
from one explicitly selected successful Silver receipt. The source registry
and research companion remain independent of this platform's storage.

The approved Silver run for PR #112 (its evidence is kept in the operator's private cutover ledger)
verified 331,134 cells across six Parquet tables and reproduced identical
outputs on replay. Gold does not retrieve the upstream APIs or recalculate
the Bronze/Silver layers.

## Tables and grain

| Table | Unique key | Expected rows |
| --- | --- | ---: |
| country_economy_year | country_iso3, year | 1,023 |
| country_wealth_year | country_iso3, year | 858 |
| eurostat_sector_year | level, geo, sector, year | 31,248 |
| eurostat_concentration_year | level, geo, year | 1,736 |

The country economy panel contains the eight WDI indicators, derived GDP per
capita in the corresponding unit, year-over-year real GDP and real GDP per
capita growth, broad-sector shares, nonmanufacturing industry, the GDP-share
residual, and three-/four-sector HHI and effective-sector counts. It keeps
the 33-country acquisition grid, not a global population or an imputed panel.
Growth requires consecutive years and a strictly positive previous value.
Per-capita ratios require positive population. HHI requires all disjoint
nonnegative components and a positive sum; manufacturing is nested in industry.

The wealth panel retains all seven published CWON indicators separately in
real chained 2019 USD per capita. The renewable and nonrenewable natural
capital, foreign asset and foreign liability column names follow the original
provider labels. No component is summed to reconstruct total chained wealth.
The panel also joins WDI real GDP per capita and its annual growth at the exact
country/year key. Missing and absent wealth remain null; indicator presence
counts and the total-wealth presence field remain available. Bulgaria's
unusual 1996 baseline is flagged, not edited.

The sector panel uses only the fixed EU-27 countries and the published
EU27_2020 aggregate over 1995–2025. It selects annual gross value added
(B1G, CP_MEUR and CLV20_MEUR) and total employment hours (EMP_DC, THS_HW).
It retains the original A10/A64 classification, GVA, hours, presence and
flags; shares use the published total at current prices. Productivity is
real GVA in million EUR divided by thousands of hours, multiplied by 1,000.
Year-over-year changes require consecutive years and a positive prior level.
The published EU aggregate is not an extra country to sum. A10 manufacturing
is an overlay within B-E; A64 telecommunications and detailed health
subsections are overlays. There is no summation of chain-linked volumes.

The concentration panel uses the disjoint A10/A64 partitions. It retains
observed counts, sector sums and residuals. HHI and effective-sector counts
are null unless all expected sectors are nonnegative, the sector sum and
reported total are positive, and the absolute reconciliation residual is
at most 0.5 percentage points. A64 omits section U; the residual is visible,
not silently replaced by zero. No country ranking of intrinsic resilience
is produced.

## Local execution

Retain the successful Silver receipt and the four trusted handoffs generated
by the Bronze workflow. From the platform Python directory, after installing
the analytics extra:

```bash
poetry install --extras analytics
poetry run data-platform-lab gdp-resilience-gold \
  --sources ../configs/gdp-resilience-sources.json \
  --handoff-dir ../data/manifests/gdp-resilience-handoffs \
  --silver-receipt ../data/manifests/gdp_resilience_silver_RUN_ID.json \
  --silver-root ../data/silver

# Repeat the same command with --apply to materialize, then repeat to replay.
```

The preview checks the receipt and independent handoff inventories without
opening Parquet files or creating output directories. The operator selects
the Silver root; absolute file paths in the receipt are ignored. Apply checks
all six file hashes, row counts, column types, unique grain, missingness and
canonical source lineage, and loads the tables into an in-memory DuckDB
connection. Gold uses packaged SQL, not arbitrary supplied SQL.

Outputs are written to
`data/gold/gdp-resilience/v1/<vintage_sha256>/<table>.parquet`.
The vintage fingerprint is calculated from the sorted six input table
identities, registry commits, handoff and Silver hashes, and Silver model
version. It does not depend on execution time or the machine's receipt paths.
Each output carries that fingerprint. A successful receipt records the
Silver receipt hash, all six input hashes, SQL model hashes, source
attribution, output counts, hashes and published/reused state.

The writer stages all four tables and validates persisted row equality
before promotion, checks all existing destinations before writing, and
reuses identical files without changing their bytes. An incompatible
existing result fails closed. Use a single controlled writer per vintage
and the locked DuckDB environment; this is not a distributed transaction.

## Acceptance and boundary

The integration workflow reproduces Bronze, Silver and Gold, independently
checks the four Gold row counts and the manuscript's numerical anchors,
and verifies byte-identical replay. The research's original evidence and
code are unchanged. Gold does not compute shock counterfactuals, wealth
endpoint sensitivity panels, substitution simulations, or causal estimates.
Those remain in the research companion.

Hosted R2 loading, PostgreSQL/Neon publication and read-only serving are
separate explicit operator and implementation steps. No credentials,
hosted writes, automatically selected latest vintage or production deployment
are required for this local analytical model.
