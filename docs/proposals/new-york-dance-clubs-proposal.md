> Copied from data-platform-lab at 41d96ff (docs/new-york-dance-clubs-proposal.md).

# New York dance clubs and NYPD murders: platform proposal

Status: **canonical sources registered, platform ingestion not enabled**.
This proposal defines the intended platform contract for two datasets used together, with a third that
is already registered. The first is three small hand-compiled tables about New York dance clubs: sixteen
venues and parties with opening and closing years and a coded cause for each closing, twenty-two dated
events on licensing, policing, galleries and rezoning, and seventeen reported figures with their basis.
The second is the NYPD historical murder table, 1939-2017, transcribed from the press release of
5 January 2018. The third, reused unchanged, is the BLS CPI rent snapshot `bls-cpi-rent-us-metros`. This
note does not enable ingestion, curation, PostgreSQL publication or serving.

The registry holds the two new datasets as canonical, `new-york-dance-clubs-1977-2018-2026-12-03` and
`nypd-murders-1939-2017-2026-12-03`, added on branch `data/new-york-dance-clubs-1977-2018-2026-12-03` of
`DiogoRibeiro7/data` at commit `83ac6af93292f7520abaeb4c4d637ae31295fad3` (record the merge commit here
once it exists). The club tables are an author compilation under CC BY 4.0. The murder table is a
transcription of facts from a public record of the City of New York, so stored snapshots already exist
and redistribution is settled.

## Why keep it

The NYPD murder table is a general input. Annual counts back to 1939 support any study of crime in New
York or of the 1990s decline, and the table can be replaced by an official file when one can be stored.
The club tables grow by rows: another venue with its dates and cause of closing, another dated licensing
or zoning event, another reported figure with its basis. With the timelines already registered for
Detroit, Berlin, Ibiza and Portugal, they support comparisons of how dance scenes formed and ended in
different cities. The first consumer is `Medium-Blog/new-york-dance-clubs`.

## Source

| Property | Selected value |
| --- | --- |
| Registry IDs | `new-york-dance-clubs-1977-2018-2026-12-03` (canonical, CC BY 4.0), `nypd-murders-1939-2017-2026-12-03` (canonical, transcription of a public record) |
| Files | `venues.csv` (16 rows), `events.csv` (22), `reported_figures.csv` (17), `nypd_murders_1939_2017.csv` (79) |
| Keys | name (one row per venue run), year + subject, subject + measure + year, year |
| Provenance | Source URL per row of the club tables, press release URL for the murder table |

Source characteristics the platform must preserve rather than repair:

- The venue table is a selection named in one essay, not a census. Keep `kind`, `cause_primary` and
  `cause_secondary` as coded, and keep `last_documented` for parties that continue. Shares of closings
  by period describe the selection, not the city.
- Causes are a reading of the cited source. `business_other` covers rent arrears, business decisions
  and closings whose reason the sources do not give. Never infer a cause where the row has none.
- The murder table prints rates truncated to one decimal and holds two rows (1959 and 1960) whose
  printed rate does not follow from the count and population. Keep the values as printed and use the
  counts for comparisons, since the population basis changes only at census or estimate updates.
- Reported figures keep their `basis` and `unit` as printed, including industry association claims and
  orders of magnitude. Never sum or average across measures.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore. Verify hashes before promotion and keep the registry commit, licence and source URLs. |
| Silver | One typed table per file with years as integers, dates as ISO dates where printed, causes as controlled codes and murders as integers. Duplicate keys are rejected and unreported values stay null. |
| Gold | Venue lifetimes by kind, closings by period and cause, murder counts with changes between named years, and the joined view of closings against murders and against real rents from `bls-cpi-rent-us-metros`. |
| Vintage | Dataset IDs, registry commit, file hashes and retrieval date. Each extension of the club tables, and an official murder file replacing the transcription, is a new canonical dataset. |

The aggregations the Gold layer must reproduce are sections 1 to 4 of `analysis.py` in Medium-Blog
`new-york-dance-clubs`.

## Next snapshot

Store the NYPD release itself, or the NYPD historical crime file, when the publication portal can be
reached, and compare it with the transcription row by row. Add venues to the club tables with the same
coding (the Saint, Nell's, Save the Robots and the West 27th Street clubs of the 2000s), each with its
source URL.
