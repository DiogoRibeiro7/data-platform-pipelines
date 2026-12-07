> Copied from data-platform-lab at 41d96ff (docs/portugal-public-contracts-panel-proposal.md).

# Portuguese public contracts panel: canonical source proposal

Status: **blocked on a merge and a trusted handoff**. The input is a canonical dataset of the data
registry on an unmerged branch; its raw files are not stored anywhere (16-77 MB each, replaced by IMPIC
every two weeks, and they name suppliers who are natural persons), so the platform receives only the
pseudonymised extract. This proposal defines the intended consumer contract for a contract-level table
of Portuguese public procurement since 2012. It does not enable ingestion, curation, PostgreSQL
publication or serving.

## Why keep it

Part 2 of *Public Investment, Debt and the Rules* (`Medium-Blog/portugal-procurement-thresholds`) is the
first consumer: bunching at the direct-award limits, the cumulative cap of article 113(2), repetition of
suppliers and the price value of a bid. The same table answers later questions of the series (EU funds
and how fast they are contracted, Part 6) and any audit of procurement by buyer, sector or region. Each
yearly file takes about 15 seconds to stream from JSON; a curated table avoids repeating that and the
legal-basis classification in every project.

## Proposed source

| Property | Selected value |
| --- | --- |
| Registry dataset | `portal-base-contracts-extract-2026-11-29` (branch `consumer/medium-blog-portugal-procurement-thresholds`, commit `76691b86`; record the merge commit here once it exists) |
| Upstream | IMPIC, Portal BASE, dados.gov.pt dataset `66d72d488ca4b7cb2de28712`, files of 29 November 2026 |
| Coverage | 2,305,354 contracts signed 2012 to 29 November 2026, one gzipped CSV per signing year, 42 columns |
| Context | `ine-portugal-municipal-population-2023` (municipal population) and `eurostat-government-ppp-off-balance-2026-12-01` (same branch) |

Source characteristics the platform must preserve rather than repair:

- Suppliers are integer codes in order of first appearance across 2012-2026; there are no names. Do not
  re-identify them by joining the raw files.
- The `regime_raw` field says which code governed the procedure (DL 18/2008, DL 111-B/2017, DL 177/2026,
  regional decrees of the Azores and Madeira, special decrees). Contracts signed in 2018 appear under both
  national codes, because a code applies to procedures started after it took effect.
- Simplified direct awards (article 128, below EUR 5,000) are almost absent except in 2020-2022.
- Base prices of multi-lot procedures cover all lots while the contract covers one; `n_lots` must travel
  with prices.
- Bidder counts are missing (zero) for about a quarter of competitive procedures; `bidders` and
  `proposals` are two different fields and disagree for some tenders.
- Legal bases are free text; the regional regimes cite their own articles.

## Intended contract

A silver table keyed by `contract_id`, typed (dates, prices in euros, counts), with the raw text fields
kept beside three derived classifications: procedure family, contract family (goods and services, works,
mixed, other) and legal-basis kind (value-based direct award, prior consultation, tender below and above
EU thresholds, material criteria, framework). A gold view per buyer and year with counts and values by
kind, and a buyer dimension with type (municipality, parish, health, education, other) and, for
municipalities, the INE code and population. Consumers pin the registry commit.

## Handoff requested

1. Merge the registry branch and record the merge commit above.
2. Hand off the extract and the two context datasets at that commit; ingest the CSVs without
   modification and build the silver table.
3. Register the platform as a consumer of the three datasets.
