> Copied from data-platform-lab at 41d96ff (docs/spending-line-multipliers-panel-proposal.md).

# Spending-line multipliers panel: canonical source proposal

Status: **blocked on a merge and a trusted handoff**. The new input is a canonical dataset of the data registry on
an unmerged branch. The four reused inputs are canonical or external references on `main`. This proposal defines
the intended consumer contract for a quarterly EU27 panel of general government expenditure by spending line,
next to output and private consumption, with the annual split of cash benefits by social protection function and
the Commission's archived forecasts of each line. It does not enable ingestion, curation, PostgreSQL publication
or serving.

## Why keep it

Part 7 of *Public Investment, Debt and the Rules* (`Medium-Blog/spending-line-multipliers`) is the first consumer.
It asks six spending lines the same question (what happens to GDP and private consumption when the line moves
by one euro) with local projections on quarterly data, growth forecast errors in the Commission's autumn
forecasts, and annual data that separate pensions from the other cash benefits. Any later work on fiscal
multipliers, consolidation composition or the cyclical behaviour of transfers needs the same panel, and Eurostat
revises the quarterly accounts every release, so a dated copy is the only way to reproduce a given estimate.

## Proposed sources

| Property | Selected value |
| --- | --- |
| New registry dataset | `eurostat-government-spending-lines-2026-12-02` (branch `consumer/medium-blog-spending-line-multipliers`, commit `1fb3eeaa`, record the merge commit here once it exists) |
| Reused registry datasets | `eurostat-government-subsector-accounts-2026-12-01` (commit `f45d692f`), `eurostat-government-spending-gdp-2026-11-28` (commit `09351da3`), `ec-ameco-autumn-2026-2026-11-27` (commit `572cdcfc`) and the external reference `ec-ameco-vintages-2011-2021` |
| Quarterly expenditure | Eurostat `gov_10q_ggnfa`, S13, million euro, not seasonally adjusted, 18 transactions (TE, TR, D1PAY, D62PAY, D632PAY, P2, D3PAY, P51G, D41PAY and the remaining expenditure items), 1995-Q1 to 2026-Q2 |
| Quarterly output | Eurostat `namq_10_gdp`, seasonally and calendar adjusted, 2020 chain-linked volumes and current prices: GDP, household and NPISH consumption, government consumption, investment, exports and imports |
| Cash benefits by function | Eurostat `gov_10a_exp`, COFOG 10 and its seven groups, for D62, D632, D1, P2 and TE, 1995-2025 |
| Forecasts | AMECO autumn releases 2011-2018: compensation of employees, social benefits other than in kind, transfers in kind via market producers, intermediate consumption, subsidies, gross fixed capital formation, revenue, GDP in volume and value, the deflator, private consumption, unemployment and debt |

Source characteristics the platform must preserve rather than repair:

- Eurostat publishes the quarterly transactions seasonally adjusted for four member states only. Keep the raw
  series in bronze and silver. A seasonal adjustment is an analytical choice and belongs in the consumer.
- Extra months' pay (June and December in several countries) and their suspension or spreading in 2012-2013
  (Spain, Portugal) change the seasonal pattern of compensation of employees. Do not smooth these.
- Quarterly government data start in 1995 for some countries, 1999 for most, 2001 for Austria and 2002 for
  Germany, Estonia and Ireland. Social transfers in kind are zero in some quarters for Cyprus and Latvia, and
  gross fixed capital formation is negative in one Slovak quarter (asset sales).
- The old-age item of `gov_10a_main` (`D62PAY_GF1002`) is missing for seven member states. The COFOG table covers
  all 27, with 2024 as the last year for most.
- Irish GDP has recorded multinationals' accounting since 2015 (real growth of 24.5% that year). Keep it, and flag
  it so that ratios to GDP are not compared blindly.
- AMECO releases before autumn 2014 follow ESA 1995 and use other reference years for volumes. Romania is `ROM`.

## Intended contract

Silver tables: `government_quarterly` keyed by `member_state`, `quarter`, `transaction` with the raw value in
million euro, `national_accounts_quarterly` keyed by `member_state`, `quarter`, `item`, `unit`,
`social_protection_annual` keyed by `member_state`, `year`, `cofog`, `transaction`, and `forecast_vintage` keyed by
`release`, `member_state`, `series`, `year`. Gold views: each line in real terms deflated by the GDP deflator,
its quarterly change as a share of the previous quarter's GDP, the old-age and survivors' share of cash benefits,
and, for each release and target year, the planned real change of each line and the growth forecast with its
later outturn.

## Handoff requested

1. Merge the registry branch and record the merge commit above.
2. Hand off the new dataset at that commit and the reused ones at their commits, ingest the raw files without
   modification and build the silver tables.
3. Register the platform as a consumer of the five inputs.
