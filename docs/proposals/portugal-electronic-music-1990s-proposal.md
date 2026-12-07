> Copied from data-platform-lab at 41d96ff (docs/portugal-electronic-music-1990s-proposal.md).

# Portuguese electronic music and Portugal's age structure: platform proposal

Status: **canonical sources registered, platform ingestion not enabled**.
This proposal defines the intended platform contract for two datasets used together. The first is a
Eurostat snapshot for Portugal, live births (`demo_gind`, indicator `LBIRTH`) and population on
1 January by five-year age group from 15 to 64 and in total (`demo_pjangroup`), 1960-2025. The second
is three small hand-compiled tables about Portuguese electronic dance music, a dated timeline of clubs,
raves, records, press, festivals and the 2016-2026 revival, a long table of reported figures with the
basis of each, and Kaos Records catalogue milestones. It does not enable ingestion, curation,
PostgreSQL publication or serving.

The registry holds both as canonical datasets, `eurostat-portugal-births-age-groups-2026-12-02` and
`portugal-electronic-music-1990s-2026-12-02`, added on branch
`data/portugal-electronic-music-1990s-2026-12-02` of `DiogoRibeiro7/data` at commit
`d34e2bc4d780503731bdd1ea5302ad1e48fa5da0` (record the merge commit here once it exists). The
Eurostat files are stored under Eurostat's free re-use policy and the music tables are an author
compilation under CC BY 4.0, so stored snapshots already exist and redistribution is settled.

## Why keep it

The Eurostat snapshot is a general demographic input. Births and five-year age groups for one country
support cohort questions in any study about a generation: its size at birth, the size of the age band
it fills at a given date, and the same birth years followed across decades. Other countries can be
added as new snapshots with the same query. The music tables grow by rows: a new dated event, a new
reported figure with its basis, a new catalogue milestone. With the timelines already registered for
Detroit, Berlin and Ibiza, they support comparisons of when scenes formed, peaked and were revived.
The first consumer is `Medium-Blog/portugal-rave-decade`.

## Source

| Property | Selected value |
| --- | --- |
| Registry IDs | `eurostat-portugal-births-age-groups-2026-12-02` (canonical, Eurostat re-use policy), `portugal-electronic-music-1990s-2026-12-02` (canonical, CC BY 4.0) |
| Files | `demo_pjangroup_pt.json` (11 age categories by 66 years), `demo_gind_pt.json` (67 years, 2025 the last with a value), `timeline.csv` (28 rows), `reported_figures.csv` (14), `kaos_catalogue_milestones.csv` (7) |
| Keys | age + time, time, year + subject + category in file order, subject + measure + year, catalogue_number |
| Provenance | Exact API URL per Eurostat file, source URL per row of the music tables |

Source characteristics the platform must preserve rather than repair:

- Eurostat flags 1 January 2022 with `b` (break in series) for every age group and the total. Keep the
  flag in Silver and never compute growth across it without labelling the result.
- The age query holds five-year bands from 15 to 64 and the total, not the full age distribution.
  Shares are of the total population, and sums of bands are below the total by design.
- The timeline is a documented list, not a census of clubs or raves. Counts of rows by period describe
  the record that survives. Keep `category`, `place` and `note`, and keep implied or contested years
  (Frágil from the 16 years counted before Lux, Kaos dated 1992 or 1993) flagged in the note.
- Reported figures are claims with their basis (artist biography, press of the time, film coverage,
  chart listing, box office). Keep `basis` and `unit` as printed, including "at least" and "order of
  magnitude". Never sum or average across measures.
- Kaos catalogue numbers follow two schemes, year-coded (K 93102, KCD9815) and a K-sequence (K11, K50,
  K51, K60CD). Differences within the K-sequence are an upper bound on releases, not a count. Keep a
  release title null when the source does not show it.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore. Verify hashes before promotion and keep the registry commit, licence and API URL. |
| Silver | Births as year and count, population as year, age band and count with the status flag, and one typed table per music file with years as integers, dates as ISO dates where printed and values as decimals with their unit. Duplicate keys are rejected and unreported values stay null. |
| Gold | Population aged 20-29 as level and share with the break labelled, births by birth cohort defined from a decade of interest, the same birth years followed between two dates, and the timeline by period and category. |
| Vintage | Dataset IDs, registry commit, file hashes and retrieval date. A new Eurostat release or another country is a new canonical dataset, and so is each extension of the music tables. |

The aggregations the Gold layer must reproduce are sections 1 to 4 of `analysis.py` in Medium-Blog
`portugal-rave-decade`.

## Next snapshot

When Eurostat publishes population on 1 January 2026 and births for 2025 in full, take a new snapshot
with the same query and compare the overlapping years for revisions. Add dated events and reported
figures to the music tables as the revival continues (screenings, reissues, compilations), each with its
URL, and complete the Kaos Records catalogue if a full discography becomes reachable.
