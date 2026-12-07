> Copied from data-platform-lab at 41d96ff (docs/postwar-settlement-panel-proposal.md).

# Postwar settlement panel: canonical source proposal

Status: **blocked on canonical registry promotion and a trusted handoff**.
This proposal selects real sources and defines the intended consumer contract for a
country-year panel of distribution, labour-market and health indicators for the United
States, the United Kingdom and eleven continental and Nordic European countries since
1960, with a companion series of American survey shares since 1952. It does not enable
ingestion, curation, PostgreSQL publication or serving.

The data registry has external-reference records for every input, added on branch
`source/social-contract-break-dates` of `DiogoRibeiro7/data` at commit
`cca1c100327362bdf4a3b9fd41f0971296a10085` (record the merge commit here once it exists):
`owid-datasets-inequality-and-trust`, `oecd-union-density-life-expectancy`,
`anes-time-series-cumulative-1948-2016`, and the 24 November 2026 re-issue recorded in
`ec-ameco-autumn-2026`. None of them is a canonical dataset, so no registry commit can
yet be supplied as a source pin for a handoff.

## Why keep it

The panel answers questions that keep coming back in the Medium work: when the labour
share, union density, top incomes, unemployment and life expectancy turned, and how the
United States and Britain moved against Europe. The first consumer is
`Medium-Blog/social-contract-break-dates`. Each future question of this kind now
re-downloads seven files and rebuilds the same panel.

## Proposed source

Proposed registry ID for a future canonical snapshot: `postwar-settlement-panel-inputs`
(not yet registered).

| Property | Selected value |
| --- | --- |
| Countries | USA, GBR, AUT, BEL, DNK, FIN, FRA, DEU (with West Germany `D_W` to 1990), ITA, NLD, NOR, SWE, CHE |
| Top incomes | WID pre-tax national income, top 1% share (`P99-P100`), equal-split adults; World Wealth and Income Database (2018) fiscal-income top 1% as a check; both from `owid/owid-datasets` at commit `6155d4ca1ea14ef30e753010a25521eeb416e8a2` |
| Labour market | AMECO adjusted wage share `ALCD0` and unemployment rate `ZUTN`, 1960-2025 outturns (bulk file `ameco0.zip`, members dated 2026-11-24) |
| Unions and health | OECD trade union density (`DSD_TUD_CBC@DF_TUD`, `PT_SAL`) and life expectancy at birth, both sexes (`DSD_HEALTH_STAT@DF_LE`, `LFEXP.Y.Y0._T`), 1960-2024, retrieved 2026-11-28 |
| American surveys | ANES Time Series Cumulative Data File 1948-2016 (`anesr` at commit `21a6c66b1467c73d994700ae14ba72fb7d9c11cb`): trust in government, party identification, two-party vote, race, political South, weight `VCF0009z`; GSS interpersonal trust 1972-2018 (same OWID commit) |

### Existing pins, and what is missing

The registry records carry byte counts and SHA-256 hashes for all seven files. The three
GitHub files are immutable at their commits. The two OECD responses were downloaded twice,
20 seconds apart, with byte-identical results; AMECO is replaced at every Commission
forecast and was already re-issued once within the autumn 2026 release. The OECD and
AMECO hashes therefore identify a retrieval that can be repeated only while the publisher
serves the same bytes. No snapshot is stored anywhere.

### Rights and interpretation

Redistribution is unresolved for every input except AMECO (Commission reuse policy): WID
and NORC terms for mirroring were not reviewed, the OECD union series come from the
OECD/AIAS ICTWSS database, and the ANES file is a third-party copy of a file ANES
distributes after registration. Registry review must settle this before any canonical
snapshot. Preserve query, commit, retrieval date and licence link with every output.

Source characteristics the platform must preserve rather than repair:

- OECD life expectancy for the United Kingdom is missing in 1962-1969 and 1972-1979, for
  Denmark in 1961-1966 and for Italy in several 1960s years. Union density for the
  United States is missing in 1981-1982 and for France before 1971. Missing years stay
  missing; the consumer fills interior gaps of at most three years and records which.
- WID pre-tax shares for Germany, the Netherlands and Switzerland are biennial before
  1980, and the WWID 2018 file stores shares as fractions of one under a column named
  "Pre-tax national income". Keep the units and the column semantics explicit.
- AMECO has separate West German (`D_W`) and unified German (`DEU`) series. The splice
  at 1990/1991 is a modelling choice of the consumer, not a source property.
- ANES shares are survey estimates with year-specific sample sizes; keep respondent-level
  rows so that a consumer can resample them.

## Registry promotion requested

Prepare a separately reviewed change in `DiogoRibeiro7/data`; this platform proposal makes
no upstream changes.

1. Resolve rights for the WID, GSS, ICTWSS and ANES inputs and update the records.
2. Acquire the OECD and AMECO responses once more, store them under `raw/` with the
   GitHub files if rights allow, and preserve their hashes; never label later downloads
   as this snapshot.
3. Add canonical `README.md` and schema-valid `metadata.yaml` under
   `datasets/postwar-settlement-panel-inputs/`, keeping the original queries and commits as
   acquisition provenance.
4. Register this platform as a consumer against an exact reviewed implementation commit.
5. After merge, record the full registry commit and generate the v1 handoff with
   `--verify-local` and `--verify-checkout`.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact source files in the content-addressed BlobStore; verify every hash before promotion; keep source, commit and licence lineage. |
| Silver | One typed row per source, country, indicator and year, every SDMX dimension and AMECO code kept as a string, with observation status. ANES at respondent level with the selected variables and weight. Reject duplicate keys instead of keeping the first. |
| Gold | Country-year panel: top 1% pre-tax share, fiscal top 1% share, adjusted wage share, unemployment rate, union density, life expectancy; a filled-gap flag per cell; the German splice as an explicit, versioned rule. A year-by-group table of weighted ANES shares. |
| Vintage | Dataset ID, exact registry commit, source hashes, model version and collection date; a later OECD or AMECO release creates a separate vintage. |

The derivation the Gold layer must reproduce is `panel.py` in Medium-Blog
`social-contract-break-dates`. Before enabling any adapter, add bounded synthetic fixtures
for duplicate keys, long and short gaps, the German splice, unit drift (fractions against
per cent) and revision isolation. No publication or acceptance result exists yet.
