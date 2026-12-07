> Copied from data-platform-lab at 41d96ff (docs/san-francisco-dance-floor-proposal.md).

# San Francisco AIDS deaths, Ellis Act evictions and dance floors: platform proposal

Status: **canonical sources registered, platform ingestion not enabled**.
This proposal defines the intended platform contract for three datasets used together, with a fourth that
is already registered. The first is Table 10 of the San Francisco Department of Public Health preliminary HIV
surveillance annual report for 2025, AIDS diagnoses, deaths and persons living with AIDS by year, 1980-2025,
transcribed by hand. The second is Ellis Act eviction notices filed with the San Francisco Rent Board by Rent
Board year, 1997-98 to 2025-26, with owner move-in, no-fault and total notices for the years covered by a
Budget and Legislative Analyst exhibit. The third is four small hand-compiled tables about San Francisco
dance culture: twelve venues and parties with coded closing causes, thirty-nine dated events, the population
of Burning Man 1986-2025 and thirteen reported figures with their basis. The fourth, reused unchanged, is the
BLS CPI rent snapshot `bls-cpi-rent-us-metros`. This note does not enable ingestion, curation, PostgreSQL
publication or serving.

The registry holds the three new datasets as canonical, `sfdph-aids-cases-deaths-1980-2025-2026-12-04`,
`sf-rent-board-ellis-notices-1997-2026-2026-12-04` and `san-francisco-dance-floor-1966-2025-2026-12-04`, added
on branch `data/san-francisco-dance-floor-2026-12-04` of `DiogoRibeiro7/data` at commit
`d0b18df8f643aa6e95cd330d8f0ea77656564106` (record the merge commit here once it exists). The AIDS and eviction
tables are transcriptions of facts from public records of the City and County of San Francisco, and the dance
floor tables are an author compilation under CC BY 4.0, so stored snapshots already exist and redistribution
is settled.

## Why keep it

The AIDS table is a general input. Annual diagnoses, deaths and the living population since 1980, with an
arithmetic identity that checks every row, support any study of the epidemic in San Francisco, and each
annual SFDPH report gives a new vintage to compare. The eviction series is a direct measure of the pressure
to empty rent-controlled buildings and joins naturally with the registered BLS rents and with any future
property or permit data for the city. The dance floor tables grow by rows and extend the timelines already
registered for Detroit, Berlin, Ibiza, Portugal and New York. The first consumer is
`Medium-Blog/san-francisco-dance-floor`.

## Source

| Property | Selected value |
| --- | --- |
| Registry IDs | `sfdph-aids-cases-deaths-1980-2025-2026-12-04` and `sf-rent-board-ellis-notices-1997-2026-2026-12-04` (canonical, transcriptions of public records), `san-francisco-dance-floor-1966-2025-2026-12-04` (canonical, CC BY 4.0) |
| Files | `sf_aids_by_year_1980_2025.csv` (46 rows), `sf_eviction_notices_1997_2026.csv` (29), `venues.csv` (12), `events.csv` (39), `burning_man_population.csv` (40), `reported_figures.csv` (13) |
| Keys | year, Rent Board year (start and end year), name (one row per venue run), year + subject, year, subject + measure + year |
| Provenance | Report URL for the AIDS table, source URL and source kind per row of the eviction series, source URL per row of the compiled tables |

Source characteristics the platform must preserve rather than repair:

- AIDS deaths are deaths from any cause among residents ever diagnosed with AIDS, by year of death. The 2025
  row is incomplete and each annual report revises earlier years. Keep the vintage in the dataset ID and
  never mix vintages in one series.
- The AIDS table satisfies living(t) = living(t-1) + diagnoses(t) - deaths(t) and its printed totals. Use
  both as acceptance checks on any new vintage.
- Rent Board years run from March to February. Keep both the start and end year, and never align them to
  calendar years silently.
- The eviction series has two missing years (2017-18 and 2018-19) and one derived year (2013-14). Keep them
  null or flagged, keep `source_kind`, and never interpolate.
- Ellis notices count units, not tenants, and buyouts are not notices.
- The Burning Man population is copied from one secondary table and is an estimate before the late 1990s.
  Keep the note per row where other sources differ.
- The venue table is a selection named in one essay. Keep causes as coded, with `unknown` where the sources
  give no reason, and never infer one.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore. Verify hashes before promotion and keep the registry commit, licence and source URLs. |
| Silver | One typed table per file with years as integers, Rent Board years as start and end integers, counts as integers with nulls for missing years, causes as controlled codes and dates as ISO dates where printed. Duplicate keys are rejected. |
| Gold | AIDS deaths by year with cumulative totals and period shares, real rents for San Francisco and the U.S. joined from `bls-cpi-rent-us-metros`, Ellis notices aligned to their Rent Board years, Burning Man population with growth between named years, and closings by cause. |
| Vintage | Dataset IDs, registry commit, file hashes and retrieval date. A new SFDPH annual report or a recovered eviction year is a new canonical dataset. |

The aggregations the Gold layer must reproduce are sections 1 to 5 of `analysis.py` in Medium-Blog
`san-francisco-dance-floor`.

## Next snapshot

Store the SFDPH report and the Rent Board annual reports themselves when they can be downloaded, compare
them with the transcriptions row by row, and fill 2017-18 and 2018-19 of the eviction series from the
reports for those years. Two additions would test the essay's account directly: the city's register of
entertainment permits by address and year, and commercial rents or property sales for the South of Market
and Mission districts.
