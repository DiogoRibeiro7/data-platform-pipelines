> Copied from data-platform-lab at 41d96ff (docs/detroit-berlin-techno-heritage-proposal.md).

# Techno heritage in Detroit and Berlin: platform proposal

Status: **canonical source registered; platform ingestion not enabled**.
This proposal defines the intended platform contract for five small hand-compiled tables about
Berlin's tourism and club economy, the Love Parade, Detroit's Movement festival and the public acts
that recognised or funded techno in each place. It does not enable ingestion, curation, PostgreSQL
publication or serving.

The registry holds the first snapshot as a canonical dataset,
`detroit-berlin-techno-heritage-2026-12-02`, added on branch
`data/detroit-berlin-techno-heritage-2026-12-02` of `DiogoRibeiro7/data` at commit
`2dc3af847235479b9f2a2e06a689bb5c46103ca9` (record the merge commit here once it exists). The bytes
are an author compilation under CC BY 4.0, so a stored snapshot already exists and redistribution
is settled.

## Why keep it

Two tables are series that grow: Berlin guests and overnight stays (one row per year once the Senate
publishes the year) and the recognition timeline (one row per public act, in Germany, Berlin and
Detroit). The club-culture studies table takes a new block of rows with each Clubcommission study
(2019, 2026). Together with Detroit's census population from
`house-techno-origins-and-earnings-2026-12-01`, they support recurring questions about where a music
scene's money and public status end up, set against where the music was made. The first consumer is
`Medium-Blog/detroit-berlin-techno-heritage`.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `detroit-berlin-techno-heritage-2026-12-02` (canonical, CC BY 4.0) |
| Files | `berlin_tourism_1996_2025.csv` (12 rows), `berlin_club_culture_studies.csv` (17), `love_parade_attendance.csv` (22), `movement_detroit_figures.csv` (6), `recognition_timeline.csv` (17) |
| Keys | year; study + reference_year + metric; year; year + metric; date + place + actor |
| Provenance | Source URL per row |

Source characteristics the platform must preserve rather than repair:

- The Berlin tourism table has the Senate's gaps (1996, 2006, then 2016 on). Do not interpolate. The
  2018 share of guests from abroad (45.9%) is kept as printed even though it is out of line.
- The club-culture studies are long format with units in a column; values mix millions, billions,
  euros, days, counts and percentages of survey respondents. Keep `unit` with every value.
- Love Parade attendance is mostly organisers' figures; cancelled years have no value and must stay
  null, not zero.
- Movement figures hold a lower bound or a range (`value_low`, `value_high`) and mix press estimates
  with an organiser estimate (`basis`).
- `binding_or_monetary` in the recognition timeline is the author's coding (a court ruling that
  changed a tax rate, or public money committed). Keep it as a separate column from `category`; the
  list is documented, not exhaustive.
- Euro and dollar amounts are never converted.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore; verify hashes before promotion; keep registry commit and licence. |
| Silver | One typed table per file; years as integers; dates as text with their precision (year, month or day); attendance and counts as integers; nulls kept for cancelled editions and missing bounds; reject duplicate keys. |
| Gold | Berlin guests and nights per guest by year; club-tourist spending checked against tourists x days x daily spend; recognition acts counted by place, category and `binding_or_monetary`. |
| Vintage | Dataset ID, registry commit, file hashes, snapshot date; each extension (a new year, a new study, a new act) is a new canonical dataset and a new vintage. |

The aggregations the Gold layer must reproduce are sections 3, 4 and 6 of `analysis.py` in
Medium-Blog `detroit-berlin-techno-heritage`.

## Next snapshot

When the Senate publishes the 2026 annual tourism figures, add the row. Add recognition acts as they
happen in either place, each with its URL, and record any Detroit act with money attached. Add the
next Clubcommission study as a new block of rows.
