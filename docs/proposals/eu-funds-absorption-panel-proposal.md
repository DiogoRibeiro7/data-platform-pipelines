> Copied from data-platform-lab at 41d96ff (docs/eu-funds-absorption-panel-proposal.md).

# EU funds absorption panel: canonical source proposal

Status: **blocked on a trusted handoff**. All four inputs are canonical datasets on the registry's `main` (the
three new ones merged at `332a775`, AMECO at `572cdcfc`). This proposal
defines the intended consumer contract for a member-state panel of how fast EU funds are selected, spent and
paid, next to administrative capacity and fiscal space. It does not enable ingestion, curation, PostgreSQL
publication or serving.

## Why keep it

Part 6 of *Public Investment, Debt and the Rules* (`Medium-Blog/eu-funds-absorption`) is the first consumer.
It tests whether slow spending of EU funds follows the fiscal rules or the capacity of administrations, across
three cohesion programme periods and the Recovery and Resilience Facility. The Commission's open data platform
serves only the current state of each view, and its figures are revised as programmes are amended and
closed, so the absorption curve of a given date can only be reproduced from a pinned copy. The 2021-2027
period and the 2028-2034 frame will need the same panel.

## Proposed sources

| Property | Selected value |
| --- | --- |
| Registry datasets | `ec-cohesion-absorption-2026-12-01`, `eurostat-rrf-government-flows-2026-12-01` and `world-bank-wgi-2026-12-01` (added at commit `b41876fb`, merged to `main` at `332a775`) and `ec-ameco-autumn-2026-2026-11-27` (commit `572cdcfc`) |
| Cohesion payments | Annual EU payments by member state, 2007-2013 (`kk86-ceun`), programme allocations and closure payments, 2007-2013 (`aqhg-azqx`), programme payments by year, 2014-2020 (`gayr-92qh`) and 2021-2027 (`pbbz-hmfu`) |
| Selection and spending | Planned amounts, cost of selected projects and eligible expenditure declared, by member state and fund: 2014-2020 by year (`99js-gm52`), 2021-2027 by reporting cycle (`3git-md5z`, intervention-field rows) |
| Recovery and Resilience Facility | Eurostat `gov_rrf_fa` (funds received, positions) and `gov_rrf_use` (expenditure financed), grants and loans, in euro, % of GDP and % of allocation |
| Capacity | Worldwide Governance Indicators: government effectiveness (estimate and standard error), regulatory quality, rule of law, control of corruption, 1996-2025 |
| Fiscal space | AMECO: general government debt, net lending and GDP in euros |

Source characteristics the platform must preserve rather than repair:

- Greece is `GR` in the 2007-2013 and 2014-2020 cohesion views and `EL` in the 2021-2027 ones, Romania is `ROM`
  in AMECO and `ROU` in the WGI. Map codes in silver, keep the source codes in bronze.
- The 2007-2013 annual table identifies countries by name and excludes cross-border programmes, which the
  programme table lists under `CB`.
- Cumulative payments are reported per programme and year. The current year is the year to date and must be
  flagged, not compared with full years.
- The 2021-2027 implementation view repeats every amount once per categorisation dimension. Only one
  dimension type (intervention field) may be summed.
- Payments to member states under financial assistance in 2007-2013 include a ten-point co-financing top-up.
- RRF uses can exceed funds received when a government pre-finances, so the gap is not unspent money.
- WGI estimates are relative to all countries in each year and carry standard errors. Keep both.

## Intended contract

Silver tables: `cohesion_payments` keyed by `period`, `programme`, `fund`, `member_state`, `year` with planned
amount, interim payments and total payments; `cohesion_implementation` keyed by `period`, `member_state`,
`fund`, `reference` (year or cycle) with planned, selected and spent amounts; `rrf_flows` keyed by
`member_state`, `year`, `instrument`, `item`, `unit`; `wgi` keyed by `iso3`, `year`, `series` with estimate and
standard error. Gold views: absorption by programme age and period, each member state's distance from the
period mean, selection and spending shares, cumulative RRF grant expenditure as a share of allocation, and
the matching capacity and fiscal-space covariates.

## Handoff requested

1. Hand off the three datasets at `332a775` and AMECO at its commit, ingest the raw files without
   modification and build the silver tables.
2. Register the platform as a consumer of the four datasets.
