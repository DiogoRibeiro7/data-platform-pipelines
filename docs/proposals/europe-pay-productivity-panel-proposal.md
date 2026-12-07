> Copied from data-platform-lab at 41d96ff (docs/europe-pay-productivity-panel-proposal.md).

# Europe pay and productivity panel: canonical source proposal

Status: **blocked on canonical registry promotion and a trusted handoff**.
This proposal selects real sources and defines the intended consumer contract for a
country-year panel of real pay, productivity, the wage share, the price wedge between
them, unemployment and union density for twelve EU countries since 1960. It does not
enable ingestion, curation, PostgreSQL publication or serving.

The data registry has external-reference records for both inputs, added on branch
`consumer/medium-blog-europe-pay-ratchet` of `DiogoRibeiro7/data` at commit
`c6668588038b5c08399c372b1bfe0643cbd27866` (record the merge commit here once it exists):
the 27 November 2026 re-issue recorded in `ec-ameco-autumn-2026`, and
`oecd-trade-union-density-eu12`. Neither is a canonical dataset, so no registry commit
can yet be supplied as a source pin for a handoff.

## Why keep it

Questions about European wages keep coming back in the Medium work: whether pay keeps up
with productivity, how the wage share moves through the cycle, how much of a gap comes
from the wage share and how much from consumer prices rising faster than output prices.
The first consumer is `Medium-Blog/europe-pay-ratchet`. AMECO was re-issued twice in one
week of the autumn 2026 release (24 and 27 November), so a consumer that only pins a hash
of the live file can stop working days after it is written; a stored snapshot would end
that.

## Proposed source

Proposed registry ID for a future canonical snapshot: `europe-pay-productivity-panel-inputs`
(not yet registered).

| Property | Selected value |
| --- | --- |
| Countries | AUT, BEL, DEU (with West Germany `D_W` to 1991), DNK, ESP, FIN, FRA, GRC, ITA, NLD, PRT, SWE |
| Pay and productivity | AMECO `RWCDC` (real compensation per employee, private consumption deflator, index), `RVGDE` (real GDP per person employed), `ALCD0` (adjusted wage share, % of GDP at market prices), `PVGD` and `PCPH` (GDP and private consumption deflators), 1960-2025 outturns |
| Unemployment | AMECO `ZUTN`, % of the labour force, 1960-2025 |
| Unions | OECD trade union density (`DSD_TUD_CBC@DF_TUD`, `TUD`, `PT_SAL`), 1960-2025, retrieved 2026-11-30 |
| Release | AMECO bulk file `ameco0.zip`, autumn 2026 release re-issued 2026-11-27 (7,358,991 bytes, SHA-256 `c7dabc80...341dbd`) |

### Existing pins, and what is missing

The registry records carry byte counts and SHA-256 hashes for both files. Two downloads of
each on 30 November 2026 were byte-identical. Both publishers serve only the current
vintage, so the hashes identify a retrieval that can be repeated only while the publisher
serves the same bytes. No snapshot is stored anywhere.

### Rights and interpretation

AMECO is reusable under the Commission reuse policy. Redistribution of the OECD union
series is unresolved: they come from the OECD/AIAS ICTWSS database, whose national
sources were not reviewed. Registry review must settle this before any canonical
snapshot. Preserve query, retrieval date and licence link with every output.

Source characteristics the platform must preserve rather than repair:

- `ALCD0` equals compensation per employee over nominal GDP per person employed, so
  ln(`RWCDC`) - ln(`RVGDE`) - ln(`ALCD0`) - ln(`PVGD`/`PCPH`) is a constant per country up
  to rounding (largest deviation 5e-4 log points in this release). Keep the four series
  from the same release, or the identity breaks.
- AMECO links the German index series (`RWCDC`, deflators) backwards with West German
  growth rates, but publishes `RVGDE` and `ALCD0` for unified Germany only from 1991; the
  West German levels sit under `D_W` up to 1991. The German unemployment rate before
  1991 under `DEU` is not the West German rate. The splice (West German changes to 1991,
  German changes from 1992) is a modelling choice of the consumer, not a source property.
- Union density is sparse for Greece (one year in three) and Portugal (20 scattered years),
  starts in 1978 for Spain and stops in 2019 for France. The consumer fills interior gaps of
  at most three years; longer gaps stay missing.
- OECD SDMX-CSV rows are not sorted by year within a country.

## Registry promotion requested

Prepare a separately reviewed change in `DiogoRibeiro7/data`; this platform proposal makes
no upstream changes.

1. Resolve rights for the ICTWSS-based OECD series and update the record.
2. Acquire the AMECO bulk file and the OECD response once more, store them under `raw/` if
   rights allow, and preserve their hashes; never label later downloads as this snapshot.
3. Add canonical `README.md` and schema-valid `metadata.yaml` under
   `datasets/europe-pay-productivity-panel-inputs/`, keeping the original queries as
   acquisition provenance.
4. Register this platform as a consumer against an exact reviewed implementation commit.
5. After merge, record the full registry commit and generate the v1 handoff with
   `--verify-local` and `--verify-checkout`.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact source files in the content-addressed BlobStore; verify every hash before promotion; keep source, release and licence lineage. |
| Silver | One typed row per source, country, AMECO code (or SDMX key) and year, codes kept as strings, `NA` kept as missing. Reject duplicate keys instead of keeping the first. |
| Gold | Country-year panel in log points: real pay, productivity, gap, wage share, price wedge; unemployment level and its within-source change; union density with a filled-gap flag; the German splice as an explicit, versioned rule; an identity-check column. |
| Vintage | Dataset ID, exact registry commit, source hashes, model version and collection date; a later AMECO or OECD release creates a separate vintage. |

The derivation the Gold layer must reproduce is `panel.py` in Medium-Blog
`europe-pay-ratchet`. Before enabling any adapter, add bounded synthetic fixtures for the
identity check, the German splice (levels before, changes after), short and long gaps,
unsorted SDMX rows and revision isolation. No publication or acceptance result exists yet.
