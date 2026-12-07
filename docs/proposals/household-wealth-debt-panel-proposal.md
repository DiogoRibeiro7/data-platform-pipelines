> Copied from data-platform-lab at 41d96ff (docs/household-wealth-debt-panel-proposal.md).

# Household wealth, saving and debt panel: canonical source proposal

Status: **blocked on a trusted handoff**. All four inputs are canonical datasets on the registry's `main`
(the branch with the three new ones merged at `0cdc51c`). This proposal
defines the intended consumer contract for a quarterly panel of household wealth by wealth group and an
annual panel of saving, debt and net lending by sector, for the euro area and the United States. It does
not enable ingestion, curation, PostgreSQL publication or serving.

## Why keep it

Part 4 of *Public Investment, Debt and the Rules* (`Medium-Blog/wealth-debt-demand`) is the first
consumer: who holds the claims and who owes the loans inside the household sector, who saves by income
quintile, which sector borrowed the saving, and whether household debt build-ups predict slower growth.
Part 5 (who pays at the debt limit) and Part 7 (wages and pensions as demand) need the same tables. The
ECB and OECD APIs serve only the current vintage, and the distributional accounts are revised as new
survey waves arrive, so a pinned, curated panel is the only way to reproduce a figure later.

## Proposed sources

| Property | Selected value |
| --- | --- |
| Registry datasets | `ecb-distributional-wealth-accounts-2026-12-01`, `oecd-household-distribution-sector-debt-2026-12-01`, `eurostat-income-consumption-wealth-2026-12-01` (added at commit `9ab77217`, merged to `main` at `0cdc51c`), and `ec-ameco-autumn-2026-2026-11-27` (commit `572cdcfc`) |
| Wealth by group | ECB DWA, households, quarterly 2009-Q1 to 2026-Q2: net wealth, deposits, debt securities, equity and fund shares, pension and insurance entitlements, housing, business wealth, loans for house purchase, other loans, total assets and liabilities, for the bottom 50% and deciles 6 to 10; shares of the bottom 50%, top 10% and top 5%; Gini. Euro area EA20 (`I9`) and EA21 (`I10`) and 21 countries |
| Income by quintile | OECD distributional household accounts: disposable income, saving, compensation of employees, property income (interest, dividends, rent), taxes, contributions and benefits by income quintile, in national currency |
| Sector debt and lending | OECD financial dashboard, annual: debt of households (% of disposable income), of non-financial corporations and of general government (% of GDP), net financial transactions by sector; 17 euro area OECD members and the United States |
| Propensity to consume | Eurostat icw_sr_10 and icw_res_01 (2010, 2015, 2020) |
| Macro context | AMECO: adjusted wage share, private consumption, household disposable income, GDP, net lending by sector |

Source characteristics the platform must preserve rather than repair:

- The DWA are experimental: within-group distributions come from survey waves and are interpolated
  between them. Store the published values; do not smooth or re-interpolate.
- DWA liabilities are negative numbers. Keep the sign; derive positive debt only in gold views.
- EA20 and EA21 are different fixed compositions with different shares (adding Bulgaria lowers the
  bottom 50% share by about 0.3 points in 2009). Never splice them.
- Country coverage starts at different quarters (Ireland 2013, the Netherlands 2021, for example).
- The ECB and OECD CSV responses have CRLF line endings; the registry stores the exact bytes and the
  platform must hash the bytes it received, not a normalised copy.
- OECD household debt is relative to disposable income, not GDP; converting it needs household
  disposable income, which the gold view takes from AMECO and labels as such.
- Saving by quintile is missing for the United States, Italy and Portugal in the OECD distributional
  accounts; do not fill it.

## Intended contract

Silver tables: `dwa_household_group` keyed by `area`, `quarter`, `instrument`, `group`, `unit`, with the
value in EUR millions or percent; `oecd_household_quintile` keyed by `area`, `year`, `quintile`,
`transaction`, `entry`; `oecd_sector_debt` keyed by `area`, `year`, `measure`, `unit`; `eurostat_icw`
keyed by `geo`, `year`, `quantile`, `indicator`. Gold views: shares of each instrument by bottom 50%,
middle 40% and top 10%; net claims (deposits plus debt securities minus liabilities) by group; saving
rates and propensities to consume by quintile; debt by sector in % of GDP with the euro area as the
GDP-weighted aggregate of the countries reporting in each year, and its GDP coverage.

## Handoff requested

1. Hand off the three datasets at `0cdc51c` and AMECO at its commit, ingest the raw files without
   modification and build the silver tables.
2. Register the platform as a consumer of the four datasets.
