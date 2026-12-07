> Copied from data-platform-lab at 41d96ff (docs/debt-adjustment-incidence-panel-proposal.md).

# Debt adjustment incidence panel: canonical source proposal

Status: **blocked on a trusted handoff**. Both inputs are canonical datasets on the registry's `main` (the
Eurostat one merged at `617555f`). This proposal
defines the intended consumer contract for a country-year panel of who bore the adjustment after a debt
limit: income by decile, poverty against a fixed line, deprivation, unemployment by age, education and
duration, and emigration, next to the macro and public finance series that describe the adjustment
itself. It does not enable ingestion, curation, PostgreSQL publication or serving.

## Why keep it

Part 5 of *Public Investment, Debt and the Rules* (`Medium-Blog/debt-limit-who-pays`) is the first
consumer: five euro members that lost market access or needed a programme against three countries with
their own currency, 2008-2015, and a 37-country cross-section of the unemployment cost of a current
account reversal with and without a currency of one's own. Any later episode (a household deleveraging,
another sovereign programme, the 2022 energy shock) needs the same incidence tables. EU-SILC and EU-LFS
are revised and re-weighted, and Eurostat serves only the current vintage, so a pinned panel is the only
way to reproduce a decile figure later.

## Proposed sources

| Property | Selected value |
| --- | --- |
| Registry datasets | `eurostat-debt-adjustment-incidence-2026-12-01` (added at commit `4a19b859`, merged to `main` at `617555f`) and `ec-ameco-autumn-2026-2026-11-27` (commit `572cdcfc`) |
| Income distribution | EU-SILC: decile shares and cut-off points (`ilc_di01`), mean and median equivalised income (`ilc_di03`), Gini (`ilc_di12`), in EUR, national currency and PPS, survey years 2003 onwards, every reporting country |
| Poverty and deprivation | Poverty rate anchored at 2008 by age (`ilc_li22b`), severe material deprivation by age (`ilc_mddd11`) |
| Labour market | EU-LFS unemployment rates by age and educational attainment (`lfsa_urgaed`), unemployed by duration (`lfsa_ugad`), 2000 onwards |
| Migration and prices | Emigration of nationals and of all citizens, total and ages 20-34 (`migr_emi1ctz`), all-items HICP annual index (`prc_hicp_aind`) |
| Macro and public finance | AMECO: real and nominal GDP, unemployment, compensation per employee in national currency and euros, real compensation, employees, population, exchange rate to the euro, current account, debt, primary balance, interest, stock-flow adjustment, real interest rates |

Source characteristics the platform must preserve rather than repair:

- EU-SILC income refers to the year before the survey. Keep the survey year as the key and add the income
  year as a column, never shift the key.
- National-currency amounts are in the currency of the survey year, so Cyprus is in pounds before 2008 and
  every later euro adopter changes unit. Store `NAC`, `EUR` and `PPS` side by side and let gold views choose.
- Decile shares are published to one decimal. Store them as published.
- Keep the JSON-stat `status` flag with every value. Breaks in series (UK SILC 2012 and 2017, most LFS
  series 2014 and 2021) decide which comparisons a gold view may make, so they cannot be dropped at silver.
- Small countries suppress unreliable cells (Iceland's long unemployment bands, for example). Missing stays
  missing, no imputation.
- The UK stops after 2018 (SILC) or 2019 (LFS).
- Emigration counts for Cyprus before 2012 are not comparable with later years.

## Intended contract

Silver tables: `silc_income_quantile` keyed by `geo`, `survey_year`, `quantile`, `statistic`, `unit`;
`silc_poverty_deprivation` keyed by `geo`, `survey_year`, `indicator`, `age`; `lfs_unemployment` keyed by
`geo`, `year`, `age`, `education`; `lfs_duration` keyed by `geo`, `year`, `duration`; `emigration` keyed by
`geo`, `year`, `citizenship`, `age`; `hicp_annual` keyed by `geo`, `year`, `unit`. Each row carries the
value and its status flag. Gold views: real decile means (share x 10 x mean, deflated by the HICP of the
income year), the change from a base survey to a chosen year that does not cross a break, the long-term
share of the unemployed, emigration per 1,000 residents, and the AMECO debt arithmetic (primary balance,
interest, real growth, inflation and stock-flow adjustment) by country and year.

## Handoff requested

1. Hand off the dataset at `617555f` and AMECO at its commit, ingest the raw files without
   modification and build the silver tables.
2. Register the platform as a consumer of both datasets.
