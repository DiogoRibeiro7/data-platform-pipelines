> Copied from data-platform-lab at 41d96ff (docs/sp500-buybacks-ceo-pay-proposal.md).

# S&P 500 buybacks and CEO pay aggregates: canonical source proposal

Status: **blocked on resolving reuse terms, a downloadable upstream file and a trusted handoff**.
This proposal selects real sources and defines the intended consumer contract for three
small annual series, it does not enable ingestion, curation, PostgreSQL publication or serving.

The registry has an [external-reference record][registry-record], `sp500-buybacks-ceo-pay-aggregates`,
merged into `DiogoRibeiro7/data` main by PR #332 (merge commit `ee4bcc3ca6d75e322ba86b9a97fcf6135933c70b`). It has `storage: authoritative-upstream` and
`redistribution: unresolved`. There is no canonical dataset or handoff, so no registry commit
can yet be supplied as a source pin.

## Proposed source

Proposed registry ID for a future canonical snapshot: `sp500-buybacks-ceo-pay-aggregates`
(not yet registered as canonical).

| Property | Selected value |
| --- | --- |
| Buybacks | S&P 500 buybacks per calendar year 2007-2024, USD bn, S&P Dow Jones Indices press releases |
| CEO pay | EPI realized and granted CEO-to-worker pay ratios 1965-2024, 350 largest US firms by sales, five dollar endpoints in thousands of 2024 dollars |
| Market | S&P 500 annual price return 2005-2024 (Wikipedia table) |
| Collection | Transcribed by hand from the web pages in 2026-11, not machine-fetched |

### Existing pins, and what is missing

The only pin is the SHA-256 of the transcription `src/series.py` in Medium-Blog
`stock-buybacks-ceo-wealth` at a fixed commit. It identifies the consumer's copy, not an
upstream file: the sources are press releases and a web table, with no revision identifier.
A replayable snapshot would need S&P DJI's buyback spreadsheet and EPI's downloadable series,
acquired once and stored.

### Rights and interpretation

Reuse terms for the S&P press releases and the EPI page have not been checked, so
redistribution stays unresolved. Preserve the URL, retrieval date and publisher with every output.

Source characteristics the platform must preserve rather than repair:

- 2011 buybacks were 409.0 in the first release and 405.1 later, later releases revise earlier years.
- The EPI 2024 ratio is a projection from data through August 2024, values before 1992 are backcast.
- The EPI universe (350 largest firms by sales) is not the S&P 500.
- Buyback totals are gross of share issuance to employees.

## Registry promotion requested

Prepare a separately reviewed change in `DiogoRibeiro7/data`, this platform change makes no upstream changes.

1. Check reuse terms for S&P DJI and EPI and update the record.
2. Acquire the downloadable upstream files once, store them under `raw/` with hashes.
3. Add canonical `README.md` and schema-valid `metadata.yaml` under `datasets/`.
4. Register this platform as a consumer against an exact reviewed commit.
5. After merge, record the full registry commit and generate the v1 handoff with `--verify-local`
   and `--verify-checkout`.

There is currently no canonical commit, handoff hash or platform model version to fill in.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore, verify every hash before promotion. |
| Silver | One typed row per series, year and variant (realized, granted), with units and source URL as strings, reject duplicate years. |
| Gold | Annual panel of buybacks, pay ratios and price return, with log changes computed in the model, not in the source. |
| Vintage | Dataset ID, exact registry commit, source hashes, model version and collection date, later revisions create a separate vintage. |

The derivation the Gold layer must reproduce is `timing_check.py` in Medium-Blog
`stock-buybacks-ceo-wealth`. No consumer migration is part of this proposal.

[registry-record]: https://github.com/DiogoRibeiro7/data/tree/ee4bcc3ca6d75e322ba86b9a97fcf6135933c70b/external/sp500-buybacks-ceo-pay-aggregates
