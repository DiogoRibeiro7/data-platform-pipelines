> Copied from data-platform-lab at 41d96ff (docs/eu-government-finance-panel-proposal.md).

# EU government finance panel: canonical source proposal

Status: **blocked on a trusted handoff**. Both inputs are canonical datasets in the data
registry, so no rights or snapshot question remains open. This proposal defines the intended
consumer contract for a country-year panel of general government revenue, expenditure,
investment, depreciation, interest, capital transfers and subsector balances for the EU27 since
1995. It does not enable ingestion, curation, PostgreSQL publication or serving.

## Why keep it

The series *Public Investment, Debt and the Rules* (seven Medium articles planned from the session
of 1 December 2026) keeps returning to the same budget accounts: what consolidations cut, how much
net investment there is, how a fiscal rule would judge a budget, and how much of a headline balance
comes from social security funds. Part 1 (`Medium-Blog/golden-rule-fixed-baseline`) is the first
consumer and Part 3 (`Medium-Blog/social-security-surplus`) the second: Part 3 needs the subsector
accounts in euros, not only the balances, to split each headline surplus between the State and the
social security funds and to follow the transfers between them. Part 7 (spending categories as
demand) will need the same panel. A single curated panel avoids each article rebuilding it from
JSON-stat.

## Proposed source

| Property | Selected value |
| --- | --- |
| Registry datasets | `eurostat-government-spending-gdp-2026-11-28` (commit `09351da3`), `eurostat-government-capital-subsectors-2026-12-01` (branch `consumer/medium-blog-golden-rule-fixed-baseline`, commit `9170420d`) and `eurostat-government-subsector-accounts-2026-12-01` (branch `consumer/medium-blog-social-security-surplus`, commit `f45d692f`); record the merge commits here once they exist |
| Release | gov_10a_main of 21 October 2026 for every fiscal item; nama_10_gdp of 27 November 2026 for GDP |
| Countries and years | EU27 at fixed membership, 1995-2025 (837 country-years) |
| S13 items, % of GDP | TE, TR, B9, B1G, P3, P2, D1PAY, D62PAY, D632PAY, P51G, P51C, D41PAY, D9PAY, D9REC |
| Subsectors, % of GDP | B9 for S1311, S1312 (federal countries only), S1313, S1314 |
| Subsector accounts, EUR millions | For S13, S1311, S1312, S1313, S1314: B9, TR, TE, D61REC (with D611REC, D613REC), D62PAY (with old-age D62PAY_GF1002), D632PAY, D73REC, D73PAY, D7REC, D7PAY, D4REC, D41REC, D41PAY, D9REC, D9PAY, D2REC, D5REC, D1PAY, P2, and the flows paid to the social security funds D7PAY_S1314, D9PAY_S1314, D4PAY_S1314 |
| Quarterly | B9 by subsector, EUR millions, not seasonally adjusted (gov_10q_ggnfa), 1999-Q1 to 2026-Q2 |
| Economy | B1GQ and compensation of employees D1 (nama_10_gdp of 30 November 2026), EUR millions |
| GDP | B1GQ in EUR millions (CP_MEUR) and real growth (CLV_PCH_PRE) |

Source characteristics the platform must preserve rather than repair:

- Every value is a percentage of GDP rounded to one decimal, so identities such as B9 = TR - TE hold
  only within rounding (up to 0.2 points of GDP once converted to euros and compared across years).
  Keep the published values; do not rebalance them.
- S1312 cells are flagged missing (`m`) in the 24 unitary states; that is a structural absence, not
  missing data.
- Subsector balances add up to the S13 balance (within EUR 1 million in all 804 country-years with a
  social security subsector, in EUR millions). Subsector revenue and expenditure do not: transfers
  between subsectors (D73, D9 and D4 within S13) are revenue of one subsector and expenditure of
  another, and are not consolidated in the subsector tables. Do not sum subsector TR or TE.
- Malta publishes no social security funds subsector; most countries publish quarterly subsector
  balances only from 2008-Q1 or later.
- Denmark's total revenue and balance for 2024-2025 are absent from this release.
- Provisional (`p`) and break (`b`) flags come with the values and must travel with them.

## Intended contract

A silver table keyed by `geo` and `year` with one column per item, the flag of each value, and the
release date of the source dataset; a gold view adding net investment (P51G - P51C), net capital
transfers (D9PAY - D9REC) and nominal growth. A second silver table keyed by `geo`, `sector` and
`year` holds the subsector accounts in EUR millions, and its gold view adds the general government
balance without social security funds (S13 - S1314), the regime of each country-year (surplus with
the rest of government in surplus, surplus only because of social security, deficit made smaller by
social security, deficit with social security not in surplus) and the split of the social security
balance into contributions, transfers from the rest of government, property income, benefits and
the rest, which reproduces the published balance. Consumers pin the registry commit, not the live
Eurostat API.

## Handoff requested

1. Merge the registry branches and record the merge commits above.
2. Hand off the three datasets to the platform at those commits; ingest the raw JSON-stat without
   modification and build the silver tables with the flags.
3. Register the platform as a consumer of the three datasets.
