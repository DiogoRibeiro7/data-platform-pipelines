> Copied from data-platform-lab at 41d96ff (docs/europe-quality-of-life-proposal.md).

# Europe quality-of-life country panel: platform proposal

Status: **canonical source registered; platform ingestion not enabled**.
This proposal defines the intended platform contract for a country-year panel that places the EU 27,
Norway, Switzerland and Iceland on income, prices, health, safety, climate, air quality, well-being,
migration and tourism. It does not enable ingestion, curation, PostgreSQL publication or serving.

The registry holds the first snapshot as a canonical dataset,
`eurostat-europe-quality-of-life-2026-12-01`, added on branch
`data/eurostat-europe-quality-of-life-2026-12-01` of `DiogoRibeiro7/data` at commit
`86e052ae2508f6a3616581356bdf08b00be2ef5e` (record the merge commit here once it exists). The bytes
are thirteen Eurostat API responses kept as served, because Eurostat's API returns only the current
vintage; redistribution is allowed under the Eurostat re-use policy.

## Why keep it

"Beyond GDP" comparisons come back in the Medium work: Portugal against the rest of Europe, what a
fixed income buys where, which countries people move to. Each time the same dozen Eurostat tables are
needed, and each time Eurostat has revised them. The first consumer is
`Medium-Blog/portugal-quality-of-life`, which uses one vintage. A platform panel with one vintage per
retrieval would let later work rebuild any past comparison exactly and measure how much the ranks move
when Eurostat revises a series.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `eurostat-europe-quality-of-life-2026-12-01` (canonical, Eurostat re-use policy) |
| Files | 13 JSON-stat 2.0 responses in `raw/`, 159,997 bytes in total; checksums in the registry record |
| Datasets | `prc_ppp_ind`, `ilc_di03`, `demo_mlexpec`, `hlth_hlye`, `crim_off_cat`, `ilc_mddw03`, `nrg_chdd_a`, `sdg_11_52`, `ilc_pw01`, `ilc_pw03`, `demo_gind`, `tour_occ_ninat`, `nrg_ind_ren` |
| Coverage | EU 27 aggregate, 27 member states, Norway, Switzerland, Iceland; 2015 onward (degree days from 2005; well-being waves 2013, 2018, 2021 onward) |
| Keys | `dataset`, dimension codes, `geo`, `time` |
| Provenance | Exact query string and Eurostat `updated` timestamp per file |

Source characteristics the platform must preserve rather than repair:

- Missing cells are absent from JSON-stat `value`; keep them absent, never zero.
- Iceland has no degree-day series, well-being values only for 2013 and 2018 and EU-SILC income only to
  2020; Switzerland's EU-SILC series end in 2024. Do not carry values forward.
- `demo_gind` reaches population on 1 January 2026, one year past its net-migration rate.
- Eurostat flags (`status`, provisional or estimated) are part of the response; keep them.
- `prc_ppp_ind` indices are relative to EU 27 (2020) = 100 in each year; they are not a time series of
  real growth.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | The thirteen exact files in the content-addressed BlobStore; verify each hash before promotion; keep registry commit, query string and Eurostat `updated` timestamp. |
| Silver | One long table per Eurostat dataset: dimension codes, `geo`, integer `time`, numeric value, flag. Reject duplicate keys and unknown dimension codes. |
| Gold | Country-year indicator panel with the definitions of `portugal-quality-of-life/indicators.py` (latest-year and multi-year-average rules written down), plus a vintage column. |
| Vintage | Dataset ID, registry commit, file hashes, retrieval timestamp; every new retrieval is a new canonical dataset and a new vintage. |

The country table the Gold layer must reproduce for one vintage is `indicators.build()` in
Medium-Blog `portugal-quality-of-life`. Before enabling any adapter, add bounded synthetic fixtures for
a missing cell, a flagged provisional value, a country absent from one dataset and a JSON-stat response
whose dimension order differs from the query order. No publication or acceptance result exists yet.

## Next vintage

After Eurostat's 2026 releases of `prc_ppp_ind` (summer 2027) and EU-SILC 2026: rerun the same
thirteen queries, register them as `eurostat-europe-quality-of-life-<date>`, and report how many of
Portugal's seventeen ranks moved between vintages.
