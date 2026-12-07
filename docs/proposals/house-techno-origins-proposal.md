> Copied from data-platform-lab at 41d96ff (docs/house-techno-origins-proposal.md).

# House and techno origins and earnings tables: platform proposal

Status: **canonical source registered; platform ingestion not enabled**.
This proposal defines the intended platform contract for six small hand-compiled tables about the
origins of house and techno and who earns from the industry now. It does not enable ingestion,
curation, PostgreSQL publication or serving.

The registry holds the first snapshot as a canonical dataset,
`house-techno-origins-and-earnings-2026-12-01`, added on branch
`data/house-techno-origins-2026-12-01` of `DiogoRibeiro7/data` at commit
`bccfde59c724b1b75919db0fcb4a8b0555bee2a3` (record the merge commit here once it exists). The bytes
are an author compilation under CC BY 4.0, so a stored snapshot already exists and redistribution
is settled.

## Why keep it

Two of the tables are annual series that keep growing and that the Medium work can return to:
the DJ Mag Top 100 number one (one row per poll) and Forbes' highest-paid DJs (published 2012-2019;
a later revival would extend it). Together with the reference list of founding-generation figures
they support recurring questions about who is paid and honoured in electronic music, by country
and by scene. The city population and machine tables are small reference tables. The first consumer
is `Medium-Blog/house-techno-origins`.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `house-techno-origins-and-earnings-2026-12-01` (canonical, CC BY 4.0) |
| Files | `city_population.csv` (16 rows), `roland_machines.csv` (3), `tb303_price_points.csv` (3), `forbes_top10_djs_2012_2019.csv` (80), `djmag_number_one_1997_2026.csv` (30), `founding_figures.csv` (19) |
| Keys | city + census_year; model; period; list_year + position; poll_year; name |
| Provenance | Source URL per row |

Source characteristics the platform must preserve rather than repair:

- Forbes rows are transcriptions of press reproductions; `rank_as_published` keeps ties as text
  ("9 (tie)") and `position` is the order 1-10. Do not recompute ranks from earnings.
- Country is ISO 3166 alpha-3 for the act as usually given; no race or ethnicity is recorded and
  none may be added.
- TB-303 price points mix currencies (USD, GBP) and are lower bounds; keep `currency` and `kind`.
- City population is city limits only.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore; verify hashes before promotion; keep registry commit and licence. |
| Silver | One typed table per file; years as integers; earnings as decimals in USD million; reject duplicate keys. |
| Gold | Annual series: DJ Mag number one by country; Forbes top-ten earnings by country and year; presence flags against the founding-figures list. |
| Vintage | Dataset ID, registry commit, file hashes, snapshot date; each extension (a new poll year) is a new canonical dataset and a new vintage. |

The aggregations the Gold layer must reproduce are sections 3 and 4 of `analysis.py` in Medium-Blog
`house-techno-origins`.

## Next snapshot

After each DJ Mag poll (October): add the new number one with its source and register the result as
a new dated dataset. Extend Forbes only if the list is published again.
