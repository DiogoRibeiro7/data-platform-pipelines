> Copied from data-platform-lab at 41d96ff (docs/ibiza-tourism-clubs-history-proposal.md).

# Ibiza tourism, hotel concentration and club ticketing: platform proposal

Status: **canonical source registered, platform ingestion not enabled**.
This proposal defines the intended platform contract for ten small hand-compiled tables about the
island of Ibiza: population at dated points 1900-2025, tourist lodgings and beds in Ibiza and
Formentera 1960-2000 with the concentration of hotel beds, airport passengers 2000-2025 and by month
in 2025, club ticketing figures from the IMS Business Reports 2019-2025, tourism and human-pressure
indicators for 2023-2024, and a dated timeline of venues, owners and public measures. It does not
enable ingestion, curation, PostgreSQL publication or serving.

The registry holds the first snapshot as a canonical dataset,
`ibiza-tourism-clubs-history-2026-12-02`, added on branch
`data/ibiza-tourism-clubs-history-2026-12-02` of `DiogoRibeiro7/data` at commit
`745bf0b402c721baba9ae5948deec9d995a93d05` (record the merge commit here once it exists). The bytes
are an author compilation under CC BY 4.0, so a stored snapshot already exists and redistribution is
settled.

## Why keep it

Three tables are series that grow: airport passengers (one row per year from Aena, and a monthly
table per year), club ticketing (one row per IMS report) and the timeline (one row per dated event).
The lodging and concentration tables reproduce a published historical study that later studies can
extend. Together with Spain's HICP from `eurostat-services-relative-prices`, they support recurring
questions about seasonal tourist economies: how beds, flights and nightlife revenue grow, in current
and constant prices, and who owns the capacity. The first consumer is `Medium-Blog/ibiza-history`.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `ibiza-tourism-clubs-history-2026-12-02` (canonical, CC BY 4.0) |
| Files | `ibiza_town_share_1900_1978.csv` (11 rows), `island_population.csv` (8), `airport_passengers_2000_2025.csv` (26), `airport_monthly_2025.csv` (8), `lodging_structure_1960_2000.csv` (34), `hotel_top5_companies_1970_2000.csv` (35), `hotel_concentration_indices_1970_2000.csv` (7), `club_ticketing_ims.csv` (5), `tourism_pressure_indicators.csv` (10), `timeline.csv` (27) |
| Keys | year, then year + series_type, year, period_start, year + lodging_type, year + rank, year, year, year + area + indicator, year + subject + event, in file order |
| Provenance | Source URL per row |

Source characteristics the platform must preserve rather than repair:

- Island population before 1978 is not printed. It is implied as Ibiza town's population divided by
  the town's printed share, so store the two printed columns and derive the island in Silver, with the
  rounding bound. Before 1960 the censuses count population present, from 1960 resident population.
- After 1978 the population rows mix an estimate, censuses, the municipal register and INE's annual
  census. Keep `series_type` and never compute year-to-year growth across types. For 1 January 2023
  the register and INE differ by 1,375 people.
- Beds are not printed. They are lodgings times average beds, for Ibiza and Formentera together. The
  apartment row of the source table is placed in 1970-2000 because only that placement adds up to the
  printed totals. Keep the placement documented.
- The top-five company shares are shares of hotel beds, not of all lodgings, as the Herfindahl index
  test shows (the squared shares exceed the all-lodgings index in every year). Keep the printed C5,
  which differs from the sum of shares by up to one point.
- Monthly airport rows have January to May as one period. Keep `months` and do not split it.
- IMS ticketing is nominal euros, tickets only, VIP excluded. Empty cells were not reported and must
  stay null. The 2022 ticket count and average price do not multiply to the printed revenue, and the
  row note says so.
- Human-pressure peaks are revised between releases. Keep the release used and the alternative figure
  in the note.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore. Verify hashes before promotion and keep the registry commit and licence. |
| Silver | One typed table per file, with years and counts as integers and shares and indices as decimals. Implied island population and implied beds are derived columns with their formula. Nulls are kept for unreported values and duplicate keys are rejected. |
| Gold | Implied population with series type, beds by type and year, Fiesta and C5 shares with the Herfindahl consistency check, airport passengers by year with the 2025 seasonal shares, and club ticket revenue in constant euros against events per venue. |
| Vintage | Dataset ID, registry commit, file hashes and snapshot date. Each extension (a new year of passengers, a new IMS report, a new event) is a new canonical dataset and a new vintage. |

The aggregations the Gold layer must reproduce are sections 1 to 4 and 6 of `analysis.py` in
Medium-Blog `ibiza-history`.

## Next snapshot

When Aena publishes the 2026 annual figure, add the year and a 2026 monthly table. Add the IMS figure
for the 2026 season when the 2027 report appears, with events per venue. Add dated events to the
timeline as venues open, close or change hands, each with its URL.
