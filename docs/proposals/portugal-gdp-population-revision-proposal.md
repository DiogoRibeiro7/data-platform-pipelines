> Copied from data-platform-lab at 41d96ff (docs/portugal-gdp-population-revision-proposal.md).

# Portugal's two population bases, declared wages and GDP history: platform proposal

Status: **ingestion enabled**. The [registry ingestion workflow](../registry-ingestion.md) curates the four
datasets into 13 Silver tables under the `pt-gdp-population-revision` namespace from
`configs/research-ingest/portugal-gdp-population-revision.job.json` and publishes them to the R2 research
archive on merge. The Gold panel below is still a proposal.
This proposal defines the intended platform contract for four datasets used together to study Portugal's GDP
per head across INE's June 2026 population revision. The first is eight Eurostat API responses for Portugal
(with Spain, Ireland and the EU27 where needed): the national-accounts population, the revised demographic
population, GDP and wages and salaries, employment and employees, GDP per head in euro and PPS, the headline
PPS index, the price level index and LFS employment rates. The second is the OECD's employment by place of
birth for Portugal. The third is eight World Bank World Development Indicators for Portugal, including
nominal GDP in euro and the GDP deflator since 1960. The fourth is three small hand-compiled tables: INE's
mean monthly remuneration per job declared to social security and the CGA, 2015-2025, the official anchors
(revised population, foreign residents, the growth of registered employees from the Banco de Portugal) and
five documented rebenchmarking episodes. Ingestion and Silver curation run through the workflow; the
Gold panel, PostgreSQL publication and serving below are not enabled.

The registry holds the four datasets as canonical, `eurostat-portugal-population-revision-2026-12-05`,
`oecd-migration-employment-portugal-2026-12-05`, `world-bank-portugal-gdp-history-2026-12-05` and
`portugal-gdp-population-revision-anchors-2026-12-05`, merged into `DiogoRibeiro7/data` by pull requests
#351 and #352. The ingestion job pins registry commit `88f2ad2f49eacf2d27eb0627075eb2de01dbee02`, which
contains both. Eurostat data are
reused under the Commission's reuse policy, OECD and World Bank data under CC BY 4.0, and the compiled tables
are facts from official statistics with a source per row, compiled under CC BY 4.0, so stored snapshots
already exist and redistribution is settled.

## Why keep it

The national accounts for 2021-2026 will be moved onto the revised population in March 2027. Until then
Portugal publishes GDP on one population and population on another, and every per-head comparison has to
say which. A panel that keeps both bases side by side, with their vintages, is a general input for any study
of Portuguese GDP, employment or wages per head over these years, and the March 2027 release will be a new
vintage to compare row by row against this one. The declared remuneration per job is the only series here
that does not depend on the population benchmark, which makes it the reference for testing what the
accounts captured. The World Bank history supports any long-run model of Portuguese nominal GDP. The first
consumer is `Medium-Blog/portugal-gdp-population-revision-precision`, which reruns the study
`DiogoRibeiro7/portugal-gdp-bayesian-revision` at commit `aa85afc` on these snapshots. That study holds a
forecast of the March 2027 rebenchmark, frozen with a SHA-256 checksum, which the next vintage will score.

## Source

| Property | Selected value |
| --- | --- |
| Registry IDs | `eurostat-portugal-population-revision-2026-12-05` (8 JSON-stat 2.0 files), `oecd-migration-employment-portugal-2026-12-05` (1 CSV), `world-bank-portugal-gdp-history-2026-12-05` (8 JSON files), `portugal-gdp-population-revision-anchors-2026-12-05` (3 CSV files), all canonical |
| Eurostat tables | `nama_10_pe`, `demo_gind`, `nama_10_gdp`, `nama_10_a10_e`, `nama_10_pc`, `tec00114`, `prc_ppp_ind`, `lfsi_emp_a` |
| World Bank indicators | `NY.GDP.MKTP.CN`, `NY.GDP.MKTP.CD`, `NY.GDP.DEFL.KD.ZG`, `NY.GDP.MKTP.KD.ZG`, `SP.POP.TOTL`, `SP.POP.1564.TO.ZS`, `SL.TLF.TOTL.IN`, `SL.UEM.TOTL.ZS` |
| Compiled tables | `declared_remuneration_per_job.csv` (2015, 2018-2025), `anchors.csv`, `rebenchmark_episodes.csv` (5 episodes) |
| Keys | geo + year for the Eurostat and World Bank series, REF_AREA + BIRTH_PLACE + EDUCATION_LEV + SEX + MEASURE + TIME_PERIOD for the OECD file (SDMX CSV), year for the declared wage, variable + year for the anchors, country + episode for the episodes |
| Provenance | API URL, size and SHA-256 per file in the registry manifest, retrieval date 5 December 2026, source and URL per row of the compiled tables |

Source characteristics the platform must preserve rather than repair:

- Two population bases. `nama_10_pe` (POP_NC) is the population inside every national-accounts per-head
  figure. `demo_gind` carries INE's June 2026 revision. From 2022 they differ by up to 5.6%. Keep both, named
  by basis, and never let a join pick one silently.
- Vintages. The World Bank series predates INE's September 2026 GDP revision (2024 and 2025 at 289.8 and
  306.8 bn euro) while Eurostat's current release includes it (291.2 and 308.5 bn). Keep the source in every
  row and never compare a value from one with a value from the other.
- `tec00114` was last updated in July 2026 and lags `nama_10_pc`. Keep the update date.
- The declared remuneration levels for 2015 and 2018 are derived from published growth rates, the others are
  published levels. Keep the `kind` column and never treat derived levels as observed.
- Declared remuneration is per job and monthly. The accounts' wage is per employee and annual. Keep the units
  and never rescale one into the other without recording the factor.
- The Portuguese nominal series break at the euro (mean nominal growth 16.7% in 1961-1984 against 3.8% in
  1999-2024). Keep the full history and let consumers choose the window.
- None of the rebenchmarking episodes states the population effect on GDP separately. Keep the
  `population_effect_separable` flag and never fill a number in.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore. Verify hashes before promotion and keep the registry commit, licence and API URLs. |
| Silver | One typed table per series with year as integer, values as decimals in their published unit, geography as Eurostat codes, and the population basis (`national_accounts`, `demographic`) as a controlled code. Duplicate keys are rejected. JSON-stat status flags are kept as a column. |
| Gold | An annual Portugal panel, 2015 onward, with GDP, wages, employees, employment and both populations, the gap between the bases, GDP per head on each basis, the ratio of the accounts' wage per employee to 12 times the declared wage per job, and LFS employment rates for Portugal, Spain, Ireland and the EU27. A separate long-run table of World Bank nominal GDP and deflator growth. |
| Vintage | Dataset IDs, registry commit, file hashes and retrieval date. The March 2027 rebenchmark, and any later Eurostat release, is a new canonical dataset, never an overwrite. |

The aggregations the Gold layer must reproduce are sections 1, 2, 4 and 5 of `output.txt` in Medium-Blog
`portugal-gdp-population-revision-precision`: the population gap by year, the population recovered as GDP
divided by GDP per head, the employment ratios and LFS changes, and the wage ratio *R* for 2015 and
2018-2025.

## Next snapshot

Retrieve the same eight Eurostat tables after INE's March 2027 rebenchmark and store them as a new dataset,
so that the two vintages can be compared row by row and the frozen forecast scored. Two additions would
strengthen the wage test: INE's declared remuneration per job as a downloadable table rather than release
text, so that 2015 and 2018 become observed levels, and the social security count of registered employees by
year, which would replace the single 2019-2023 growth rate used for the headcount check.
