> Copied from data-platform-lab at 41d96ff (docs/us-germany-gdp-gap-proposal.md).

# US and German GDP, household balance sheets and share prices: canonical source proposal

Status: **blocked on a trusted handoff**. All four inputs are pinned in the registry; one of them,
`oecd-household-balance-sheets-usa-deu-2026-12-04`, was added on the registry branch
`data/oecd-household-balance-sheets-usa-deu` (dataset commit `d68dc8eb`, consumer registration
`a9c96124`) and is not on `main` yet. This proposal defines the intended consumer contract for an
annual United States and Germany panel of output, prices, population, exchange rates, household income,
saving and balance sheets, and real share prices. It does not enable ingestion, curation, PostgreSQL
publication or serving.

## Why keep it

`Medium-Blog/us-germany-gdp-gap` (Medium-Blog commit `a3448f21`) is the first consumer. It splits the
ratio of US to German GDP in dollars, 1991-2025, into real GDP per head, population, GDP deflators and the
exchange rate, and tests whether consumption responds to real share prices in each country. A future
article on any two-country growth comparison, household wealth effects or the euro-dollar rate needs the
same joins: AMECO's annual national accounts, the OECD's household balance sheets and the OECD's monthly
share prices and consumer prices. The OECD API serves only the current vintage, and AMECO replaces its
file at every forecast, so a curated panel bound to the pinned bytes is the only way to rerun a figure.

## Proposed sources

| Property | Selected value |
| --- | --- |
| Registry datasets | `ec-ameco-autumn-2026-2026-11-27` (commit `572cdcfc`), `oecd-share-prices-bond-yields-cpi` (commit `4a7bae8f`), `oecd-household-balance-sheets-usa-deu-2026-12-04` (commit `d68dc8eb`, branch) |
| External reference | `shiller-sp-composite-monthly` (Datahub mirror commit `87a22842`, not stored) |
| Output and prices | AMECO `UVGD` (national currency and PPS), `OVGD`, `PVGD`, `HVGDP`, `NPTD`, `XNE`, 1960-2028 (2026-2028 forecasts) |
| Households | AMECO `UCPH`, `OCPH`, `PCPH`, `UVGH`, `UVNH`, `ASGH`, `ASNH`; West German `D_W.UVGH` 1980-1991. OECD dashboard: shares of deposits, debt securities, equity, fund shares, pensions and life insurance in financial assets; financial assets, net worth and debt in % of gross disposable income, 1995-2025 |
| Share prices | OECD monthly share price index and CPI, United States and Germany; Shiller real price and CAPE (to September 2023) |

Source characteristics the platform must preserve rather than repair:

- AMECO's German series before 1991 are West German where AMECO links them, and only for some series
  (consumption and its deflator, not household disposable income). Do not splice West Germany into a
  unified series silently; keep the area code (`DEU`, `D_W`) and expose any chained index as a gold view
  with its method stated.
- AMECO gives Germany's pre-1999 values in Deutsche Mark converted to euro units at 1.95583 ("EURO-DEM").
  The dollar conversion uses `USA.XNE / DEU.XNE`; store both rates, not their ratio only.
- AMECO years 2026-2028 are Commission forecasts. Flag them; never mix them with outturns in one column
  without the flag.
- The United States has no October 2025 consumer price index in the OECD response. Keep the gap; an
  annual average for 2025 must stay missing.
- The OECD dashboard's German equity share steps from 10.3% to 15.6% of financial assets between 2015 and
  2016. Keep it, and record it as a level shift in measurement until documented.
- OECD dashboard ratios use different denominators (`PT_FAS_S1M` share of financial assets,
  `PT_B6G_S1M` and `PT_B6N_S1M` gross and net disposable income); keep the unit code with every value.
- The Shiller mirror writes 0 for missing CAPE and earnings; convert to missing, never to zero.
- The OECD CSV responses have CRLF line endings; hash the bytes received.

## Intended contract

Silver tables: `ameco_series` keyed by `area`, `code`, `year`, with unit and forecast flag;
`oecd_household_dashboard` keyed by `area`, `year`, `measure`, `unit`; `oecd_monthly_prices` keyed by
`area`, `month`, `measure`. Gold views: the two-country annual panel (dollar ratio, PPS ratio, real GDP
per head, the four-part log decomposition from any base year), household equity and fund holdings in %
of disposable income, and annual and December real share price indices.

## Handoff requested

1. After the registry branch is merged, hand off the three canonical datasets at their merged commits,
   ingest the raw files without modification and build the silver tables.
2. Register the platform as a consumer of the three datasets.
