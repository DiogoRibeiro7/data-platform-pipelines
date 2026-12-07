> Copied from data-platform-lab at 41d96ff (docs/oecd-health-systems-panel-proposal.md).

# OECD health systems panel: canonical source proposal

Status: **blocked on canonical registry promotion and a trusted handoff**.
This proposal selects real sources and defines the intended consumer contract for
a country-year panel of mortality, health expenditure and covariates; it does not
enable OECD ingestion, curation, PostgreSQL publication or serving.

The registry has an [external-reference record][registry-record], `oecd-health-systems-panel`,
added on branch `source/oecd-health-systems-panel` of `DiogoRibeiro7/data` (record the
merge commit here once it exists). It has `storage: authoritative-upstream` and
`redistribution: unresolved`. There is no canonical OECD health dataset or handoff,
so no registry commit can yet be supplied as a source pin.

## Proposed source

Proposed registry ID for a future canonical snapshot: `oecd-health-systems-panel-inputs`
(not yet registered). Publisher: Organisation for Economic Co-operation and Development.

| Property | Selected value |
| --- | --- |
| Coverage | 38 OECD members, annual, 2000-2023 (excess mortality weekly from March 2020) |
| Mortality | Avoidable, treatable and preventable mortality, age-standardised per 100,000 (`DF_AM`); life expectancy at birth (`DF_LE`) |
| Expenditure | System of Health Accounts, constant-price USD PPP per person, share of GDP, share of health expenditure, financing schemes HF1 and HF3, function HC6 (`DF_SHA`, key `.A.EXP_HEALTH.USD_PPP_PS+PT_B1GQ+PT_EXP_HLTH._T+HF1+HF3.._T+HC6._T._T...`) |
| Covariates | Tobacco and alcohol consumption (`DF_HEALTH_LVNG_TC`, `_AC`); real GDP per person (`DF_TABLE1_EXPENDITURE_HVPVOB`); population by age (`DF_POP_HIST`) |
| Optional | Weekly excess mortality (`DF_MORTALITY_EXCESS`) |
| Collection | Retrieved 2026-11-28 through the OECD SDMX REST interface, CSV |

### Existing pins, and what is missing

The registry record carries byte counts and SHA-256 hashes for all eight responses
from 2026-11-28. Two complete downloads about 80 minutes apart were byte-identical.
Unlike the INE proposal, **no snapshot is committed anywhere**: the consumers
(`oecd-health-spending-outcomes` and `oecd-health-austerity` in Medium-Blog) download
at every run, and the retrieved bytes were never stored. The hashes identify a
retrieval that can be reproduced only while the OECD serves the same data. The
dataflows are mutable, so a replayable snapshot has to be acquired again and stored.
`sha_slim.csv` is a filtered file produced by the consumer; its hash does not
identify an OECD response and the platform should ingest the raw response instead.

### Rights and interpretation

The OECD general terms permit reuse with attribution, but rights to individual
national series are not verified, so redistribution of the bytes stays unresolved.
Registry review must settle this before any canonical snapshot. Preserve dataflow,
query, retrieval date and licence link with every output.

Source characteristics the platform must preserve rather than repair:

- Treatable mortality has no observations for Greece before 2014; Ireland starts in
  2007; Portugal has gaps in 2004-2006 and 2020-2021. Missing years stay missing.
- Real health expenditure per person shows one-year jumps of 11-28% for Luxembourg
  (2011, 2012), Sweden (2011) and Japan (2011) with no matching GDP movement. These
  look like series breaks; flag them, do not smooth or drop them silently.
- Constant-price USD PPP series can be rebased by a later OECD release, so vintages
  must stay separate.

## Registry promotion requested

Prepare a separately reviewed change in `DiogoRibeiro7/data`; this platform PR makes
no upstream changes.

1. Resolve series-level rights in the OECD Data Explorer and update the record.
2. Acquire the eight raw responses once, store them under `raw/`, and preserve their
   hashes; never label later downloads as this snapshot.
3. Add canonical `README.md` and schema-valid `metadata.yaml` under
   `datasets/oecd-health-systems-panel-inputs/`, keeping the original queries as
   acquisition provenance.
4. Register this platform as a consumer against an exact reviewed implementation commit.
5. After merge, record the full registry commit and generate the v1 handoff with
   `--verify-local` and `--verify-checkout`; supply the trusted repository, dataset and
   commit independently to the consumer.

There is currently no canonical commit, handoff hash or platform model version to fill
in. An external record or this proposal cannot substitute for those identities.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use
the established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical CSVs in the content-addressed BlobStore; verify every hash before promotion and retain source and licence lineage. |
| Silver | One typed row per dataflow, area, measure, unit and period with every SDMX dimension kept as a string, plus observation status. Reject duplicate cells and unknown dimension values rather than keeping the first. |
| Gold | Country-year panel: avoidable, preventable and treatable mortality, life expectancy, real and current health expenditure per person, expenditure share of GDP, public and out-of-pocket shares, GDP per person, population aged 65 and over, tobacco and alcohol. Nulls stay null; no interpolation; series-break flags carried as columns. |
| Vintage | Dataset ID, exact registry commit, source hashes, model version and collection date; later OECD revisions create a separate vintage. |
| Publication | A proposed curated relation, with plan, reconciliation and evidence logic shared through a narrow generalisation and a new numbered migration; existing ONS contracts untouched. |

The derivation the Gold layer must reproduce is `build_panel.py` in Medium-Blog
`oecd-health-austerity`, which the registry record references; the transformation
revision pin is added when a reviewed commit is chosen. Downstream analyses should read
the accepted publication through the read-only contract and record the query pins with
their results. No consumer migration is part of this proposal.

Before enabling any adapter, add bounded synthetic fixtures for duplicate cells,
missing years, unit and price-base drift, series breaks and revision isolation, and
verify exact-source replay and idempotent publication with disposable services. No OECD
publication or acceptance result exists yet.

[registry-record]: https://github.com/DiogoRibeiro7/data/tree/source/oecd-health-systems-panel/external/oecd-health-systems-panel
