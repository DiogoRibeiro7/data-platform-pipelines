> Copied from data-platform-lab at 41d96ff (docs/registry-ingestion.md).

# Registry ingestion to R2

The [registry ingestion workflow](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/.github/workflows/registry-ingestion.yml) turns pinned registry
snapshots into typed Silver tables in the private R2 research archive, where articles find them with
`research-data search --backend r2` and pin them in `article-data.json`. No manual steps are
required for normal ingestion.

## Add a job

1. Write a [generic Silver recipe](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/generic-silver-curation.md) under `configs/research-ingest/`. Every
   source is an exact canonical path; JSON-stat, World Bank API and SDMX-CSV responses use the reviewed
   adapters described there.
2. Add `configs/research-ingest/<name>.job.json`:

   ```json
   {
     "schema_version": 1,
     "registry_commit": "<full 40-character commit of DiogoRibeiro7/data>",
     "recipe": "configs/research-ingest/<name>.recipe.json"
   }
   ```

   Pick a registry `main` commit that contains every source file.
3. Open a pull request. The workflow checks out the registry at that commit, builds the expected
   inventory with the registry's own `scripts/mirror_to_r2.py` (stamped with the commit date, so the
   same commit always gives the same inventory), seeds the raw cache from the checkout, curates offline
   and previews the archive identity. The run summary lists every table with its row count and Parquet
   SHA-256. No secret is available to pull requests.
4. Merge. On `main` the configuration is validated first (`config check --role curated-publish
   --no-legacy`), then the same steps run and `archive-generic --backend r2 --apply` publishes the
   Parquet files and, last, the complete catalogue. The published catalogue must equal the preview.
   A separate process with an empty cache then loads every table by its exact catalogue and Parquet
   SHA-256 and searches the namespace; only after that read-back is the job recorded as accepted
   (`acceptance.json`). Matching objects are reused, so a rerun publishes nothing new.
5. Manual runs can select one job. They publish only when started from `main` with `publish`
   ticked; asking to publish from another branch fails before any work.

The curation evidence (inputs, curation manifest, archive plan, result, read-back and acceptance) is
kept as a workflow artifact for 90 days. It contains no credentials. The registry, the recipe and the
job file remain the durable record. Publishing runs share the `r2-curated-archive-writer` concurrency
group with the central research refresh.

## Credentials

The curated archive is `example-bucket` under the `research/curated` prefix, the same archive
that holds the GDP resilience catalogue, so consumers search one place. Publication uses the
platform's `curated-publish` role ([configuration](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/configuration.md)):

| Name | Kind |
| --- | --- |
| `R2_ACCOUNT_ID` | secret (derives the endpoint) |
| `DPL_CURATED_BUCKET` | repository variable, `example-bucket` |
| `DPL_CURATED_ACCESS_KEY_ID`, `DPL_CURATED_SECRET_ACCESS_KEY` | secrets: Object Read & Write token for that bucket |
| `DPL_CURATED_READ_ACCESS_KEY_ID`, `DPL_CURATED_READ_SECRET_ACCESS_KEY` | optional secrets: Object Read token for the read-back |
| `DPL_CURATED_ENDPOINT` | optional secret, only for a non-default jurisdiction |

The registry's own `R2_BUCKET`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` secrets belong to
[DiogoRibeiro7/data](https://github.com/DiogoRibeiro7/data) and its mirror bucket `example-mirror-bucket`.
They are not used here: an earlier version of this workflow expected them in this repository, so
publication failed for want of secrets. A missing or malformed setting fails the run with its name,
never its value.

## Jobs

| Job | Registry commit | Tables |
| --- | --- | --- |
| [portugal-gdp-population-revision](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/configs/research-ingest/portugal-gdp-population-revision.job.json) | `88f2ad2` | 13 tables in `pt-gdp-population-revision`: eight Eurostat tables, the World Bank WDI panel, OECD employment by place of birth, declared remuneration per job, anchors and rebenchmarking episodes |
| [eu-engel-basic-needs](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/configs/research-ingest/eu-engel-basic-needs.job.json) | `80cb913` | 17 tables in `eu-engel-basic-needs`: household budget survey structure and spending by income fifth 1988-2020, HICP indices and weights for food, rent and energy, EU-SILC housing costs, tenure, poverty after housing costs and deprivation items by poverty status ([proposal](proposals/eu-engel-basic-needs-proposal.md)) |
| [eu-wages-house-prices](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/configs/research-ingest/eu-wages-house-prices.job.json) | `e3593ff` | 3 tables in `eu-wages-house-prices`: net earnings of single workers at 50%, 67% and 100% of the average wage 2000-2025, half-yearly statutory minimum wages, and the annual house price index ([proposal](proposals/eu-wages-house-prices-proposal.md)) |
