> Copied from data-platform-lab at 41d96ff (docs/llm-political-reference-proposal.md).

# Political reference points in language models: external-source integration proposal

Status: **blocked on source-specific reuse approval, canonical promotion and a trusted handoff**. This proposal documents a reusable research contract, not a new ingestion command, deployed database, or accepted platform release. The current research companion is already reproducible without the platform. No source bytes are copied into this repository, object storage, Neon, PostgreSQL, or a serving API.

## Why keep it

The standalone Medium article *Political Reference Points in Language Models* studies the dependence of political classifications on their questionnaire, the movement of European party-position reference distributions over time, and changes in model-to-country opinion agreement across published checkpoints. The research uses three independently defined measurement systems, not a common ideological score.

The reusable value of the proposed platform integration is in versioned acquisition evidence, measurement-specific tables, and repeatable coverage-aware comparisons. Other research could reuse the CHES party-wave panel and published model-evaluation vintages without rebuilding their parsers or conflating their units. The first existing research consumer is [Medium-Blog/llm-spending-centre](https://github.com/DiogoRibeiro7/Medium-Blog/tree/aacc507e33a525e338f3fd046b52f33db29c5888/llm-spending-centre), pinned at `aacc507e33a525e338f3fd046b52f33db29c5888`. The [verified reproduction run](https://github.com/DiogoRibeiro7/Medium-Blog/actions/runs/46742608577) produced the numerical report and five figures without querying any language model.

A second research consumer now reads the same CHES file: [Medium-Blog/psd-name-outlived-party](https://github.com/DiogoRibeiro7/Medium-Blog/tree/a87feabed4e96015197ac4707feb07116d0b73c6/psd-name-outlived-party), pinned at `a87feabed4e96015197ac4707feb07116d0b73c6`. It reuses the identical vintage (634,466 bytes, SHA-256 `<sha256>`), recorded as a consumer of the registry external reference on branch `data/ches-psd-name-outlived-party`, and it needs more columns than the first consumer: the CHES party `family` code, `galtan` and `immigrate_policy` (asked from 2006 on), besides `lrgen`, `lrecon` and `vote`. Two articles parsing the same file with their own code is the duplication this proposal is meant to remove, so the Silver table below covers both. The second consumer's reproducible path stays standalone until a curated vintage exists.

## Reviewed external references

The registry PR [#323](https://github.com/DiogoRibeiro7/data/pull/323) has been merged. Its exact merge commit, `84f53d0ff204e0bd9a32014ed00ed2342c077e53`, identifies metadata and recorded file identities, **not canonical dataset bytes**.

| Registry external ID | Selected material | Current rights and acquisition state |
| --- | --- | --- |
| [rozado-llm-political-preferences-2024-v2](https://github.com/DiogoRibeiro7/data/tree/84f53d0ff204e0bd9a32014ed00ed2342c077e53/external/rozado-llm-political-preferences-2024-v2) | Corrected Zenodo v2 aggregate CSV, 957 records; 29 model labels, 10 instruments, 33 dimensions per model | Source identity verified by the research companion; redistribution unresolved |
| [ches-europe-trend-1999-2024](https://github.com/DiogoRibeiro7/data/tree/84f53d0ff204e0bd9a32014ed00ed2342c077e53/external/ches-europe-trend-1999-2024) | Official V2 trend CSV; 1,441 party-wave observations, 28 countries, seven waves | Source identity verified; redistribution unresolved |
| [ryan-held-yang-globalopinionqa-2024](https://github.com/DiogoRibeiro7/data/tree/84f53d0ff204e0bd9a32014ed00ed2342c077e53/external/ryan-held-yang-globalopinionqa-2024) | Eight published model-country similarity CSVs at upstream commit `98b5bcafaca1c202c955d332c5c6bf4338302f77` | Exact Git blob identities and SHA-256 recorded; rights for the underlying survey-derived outputs unresolved |
| [globalopinionqa-2023](https://github.com/DiogoRibeiro7/data/tree/84f53d0ff204e0bd9a32014ed00ed2342c077e53/external/globalopinionqa-2023) | Original human survey-distribution source, lineage only | CC BY-NC-SA 4.0 as recorded; not directly acquired or a platform ingestion input |
| [manifesto-project-2026a](https://github.com/DiogoRibeiro7/data/tree/84f53d0ff204e0bd9a32014ed00ed2342c077e53/external/manifesto-project-2026a) | Optional historical extension | Authenticated local acquisition only under source terms; redistribution restricted; no acquired file identity |

The first three records enumerate ten actual research input files, including their upstream URLs, byte counts and SHA-256 digests. The two remaining records do not represent additional verified input files. The [completed source audit](https://github.com/DiogoRibeiro7/data/tree/84f53d0ff204e0bd9a32014ed00ed2342c077e53/docs/llm-spending-centre-source-proposal.md) distinguishes those states.

Do not construct a canonical handoff from an external record. The current [canonical registry ingestion contract](../registry-handoff-ingestion.md) requires separately approved, stored canonical objects at a full registry commit. An external URL, upstream Git SHA, or successfully reproduced article does not satisfy this contract.

## Measurement and data-quality boundaries

- Rozado's data are published model/test/dimension means and standard deviations, not individual retakes. The 24 conversational and five base labels must be validated explicitly. Keep instruments and native units separate; preserve missing/non-finite values and distinguish absent rows from invalid numeric scores. A classification threshold belongs to an instrument. The sensitivity thresholds are hypothetical and are not estimates of national centres.
- CHES observations are expert placements of parties, not individual voter preferences. Preserve wave, country and party identifiers, general and economic dimensions, and reported electoral weights. Scores outside 0–10 and vote shares outside 0–100 remain unavailable. For each group report both equal-party and positive-vote-weighted estimates and weight coverage; withhold weighted estimates when the reported vote total exceeds 101%. The seven survey waves must not be presented as annual observations.
- The Ryan, Held and Yang files contain published similarities, not new model-generated responses. One incomplete identifier per file was excluded in the research run. Preserve the exclusion counts, distinguish unavailable-country sentinels from zero similarity, and reject out-of-range scores. Match exact question/option keys on common support across the selected checkpoints and countries. Exclude ambiguous duplicate keys. The primary support is 244 questions; the separate extension including Portugal is 100. Do not mix the denominators.
- Do not infer a shared political scale from CHES placements, questionnaire scores or country similarity values. Do not claim causal post-training effects from observational checkpoint contrasts. The underlying GlobalOpinionQA release is a lineage reference; the Manifesto Project extension is not an implemented source. No fiscal-mention dataset, neutrality audit or proprietary training corpus was collected.

## Proposed platform contracts after approval

The following are proposed logical tables and quality gates, **not existing implementations**. The first implementation should use Python and the current provider-neutral storage and receipt boundaries. Use a distinct dataset vintage for each approved release and transformation revision.

| Layer | Proposed table or artifact | Grain and content |
| --- | --- | --- |
| Bronze | Approved source objects | One immutable object per file; exact registry commit, dataset ID, path, byte count, SHA-256, citation and licence evidence; original bytes unchanged |
| Silver | `llm_questionnaire_scores` | Source vintage, model ID, instrument ID, dimension ID; original published mean and SD, model role, source-row presence and numeric validity |
| Silver | `ches_party_wave_positions` | Source vintage, country code, survey wave, party ID, party abbreviation and CHES family code; native general, economic, GAL-TAN and immigration-policy scores (immigration missing before 2006 by design), reported vote percentage, validity indicators |
| Silver | `llm_country_similarity` | Source vintage, checkpoint ID, question-option key, country code; published similarity, availability flag and source row identity; retain only the identifiers and fields covered by the rights decision |
| Gold | `llm_reference_sensitivity` | Source vintage, instrument, dimension, model cohort, reference scenario; native midpoint, IQR offset, counts below/at/above, eligible denominator, missing count |
| Gold | `ches_country_wave_reference` | Source vintage, country, wave, dimension; equal-party and vote-weighted means and medians, scored/known vote weight, coverage and withholding reason |
| Gold | `llm_country_alignment_change` | Source vintage, common-support ID, before/after checkpoint IDs, country; item count, absolute change and US-relative change, item-level sign counts |

A country-code mapping, instrument catalogue, and checkpoint-role catalogue should be explicit versioned lookup tables, not undocumented string replacements. The similarity table should use a deterministic collision-checked digest of the exact question-option key where approved, with the original text retained only if permitted. No automatic join implies numerical equivalence between the three measurement systems.

Every Silver/Gold output needs a receipt binding the source object hashes, approved registry commit, transformation code revision, schema version, and output hash. Keep the two question supports as separately identified vintages of the analytical selection, not interchangeable samples. A failed gate does not produce an accepted vintage. No automatic latest-version selection, external URL refresh, or database publication is part of this proposal.

## Acceptance criteria

The pinned [research companion](https://github.com/DiogoRibeiro7/Medium-Blog/tree/aacc507e33a525e338f3fd046b52f33db29c5888/llm-spending-centre) is the independent numerical reference. A future adapter must reproduce its applicable outputs before any platform consumer is registered:

1. Verify the approved source hashes and sizes against the exact canonical handoff; reject changed bytes, unexpected schemas and duplicate natural keys.
2. On the corrected questionnaire summary reproduce the six economic midpoint counts for conversational models (below/at/above): 24/0/0, 24/0/0, 22/0/2, 24/0/0, 20/0/4, and 4/1/19, in the companion's instrument order. Reproduce reference scenarios, party affinities and the three named Llama 2 pair summaries without pooling scales.
3. On CHES reproduce all seven waves, 1,441 party-wave records, 28 countries and the recorded Portuguese weighted economic means (5.0312 in 1999 and 5.6839 in 2024, rounded as in the companion). Preserve the distinction from the equal-party means and the missingness and weight-coverage rules.
4. On the published checkpoint inputs reproduce the 244-question primary support and 100-question Portugal extension, including the missing-identifier audit. In the primary 36 non-US checkpoint-country comparisons, reproduce 26 negative and 10 positive relative changes and 13 absolute declines. Preserve the separate Portuguese six-contrast results.
5. Exercise synthetic fixtures for malformed identifiers, duplicate keys, absent and invalid values, incompatible scales, inconsistent weights, repeated question text with different options, missing countries and checkpoint identity drift. Test idempotent replay, corrupt object rejection, atomic receipt creation, schema drift and exact read-back of any explicitly authorised sink. No live model APIs are required for these tests.

## Handoff requested and implementation gates

1. Complete dataset-specific rights review for Rozado, CHES and the eight survey-derived replication outputs. For GlobalOpinionQA-derived material, resolve the scope of upstream non-commercial and share-alike terms before approving any wider use, including a monetised publication or shared database. The software repository licence alone is insufficient. Determine whether aggregate-only use is permitted separately from copying question-level rows.
2. If the rights review establishes eligibility and cross-project reuse, propose a separate canonical registration change in `DiogoRibeiro7/data`. Use the verified source identities above; reacquire and verify the actual bytes, retaining any changed release as a distinct vintage. Do not silently mirror an external source or relabel an unapproved aggregate as canonical data.
3. After the approved canonical merge, generate and verify the existing v1 handoff for each selected dataset. Until then, the current research companion remains the runnable consumer and the platform remains unimplemented for these inputs.
4. Implement typed Silver/Gold transforms, local replay and quality tests. Only after explicit approval and an accepted local vintage consider cloud-object or PostgreSQL publication with the existing explicit write and read-back gates. Do not register an active platform consumer before an implementation and exact approved source contract exist.
5. Revisit the optional Manifesto Project only if the release is obtained under its terms and its intended use is permitted. It is not a dependency of the first implementation and must not be included in any canonical handoff without separate approval.

No scheduled collection, source download, raw-data storage, database migration, credentials, or deployment is introduced by this change.
