> Copied from data-platform-lab at 41d96ff (docs/sports-franchise-relocation-proposal.md).

# Sports franchise relocation panel: platform proposal

Status: **canonical source registered; platform ingestion not enabled**.
This proposal defines the intended platform contract for a panel of top-tier franchise relocations and
the structural guardrails against them, in the North American major leagues and European football. It
does not enable ingestion, curation, PostgreSQL publication or serving.

The registry holds the first snapshot as a canonical dataset,
`sports-franchise-relocation-1950-2025`, added on branch
`data/sports-franchise-relocation-1950-2025` of `DiogoRibeiro7/data` at commit
`e5947191a31146aeb1fb60cc5a0c213baae05b4d` (record the merge commit here once it exists). The bytes are an author
compilation under CC BY 4.0, so a stored snapshot already settles redistribution.

## Why keep it

The Medium work keeps returning to who owns clubs and whether the US franchise model is coming to
Europe. The first consumer is `Medium-Blog/franchise-relocation`, which uses one snapshot. The panel
becomes more useful as a series: one snapshot per year captures new moves (the Athletics reach Las Vegas
in 2028; expansion keeps changing the denominator) and lets the guardrail scores be revised as rules
change (a weakening of 50+1, a new league-abroad fixture, a fresh Super League attempt).

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `sports-franchise-relocation-1950-2025` (canonical, CC BY 4.0) |
| Files | `raw/relocations.csv`, `raw/league_sizes.csv`, `raw/guardrails.csv`; checksums in the registry record |
| Coverage | NFL, NBA, MLB, NHL, MLS and the big-five-plus-Portugal top divisions; 1950-2025 |
| Keys | relocations: (league, year, from_metro); sizes: (league, from_year); guardrails: (entity) |
| Provenance | League franchise histories and the Wikipedia relocation record; author classification for guardrails |

Source characteristics the platform must preserve rather than repair:

- `official_note` flags cases a league treats as more than a plain relocation (Browns/Ravens, Coyotes/Utah)
  and the second-tier status of the one European case; keep the flag, do not silently reclassify.
- `league_sizes.csv` is approximate at segment ends by design; do not "correct" it to spurious precision.
- Guardrail scores are an author classification; version any rescoring as a new snapshot.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | The three exact files in the content-addressed BlobStore; verify each hash before promotion; keep registry commit and licence. |
| Silver | Typed rows: relocations with an integer year and a controlled country code; size segments as non-overlapping year ranges per league; guardrails as booleans. Reject overlapping size segments and duplicate relocation keys. |
| Gold | A relocation-rate table (events per franchise-season by league and era) and a guardrail index, reproducing sections 1-5 of `analysis.py` in Medium-Blog `franchise-relocation`. |
| Vintage | Dataset ID, registry commit, file hashes, snapshot date; each yearly refresh is a new canonical dataset and a new vintage. |

Before enabling any adapter, add bounded synthetic fixtures for a relocation flagged as non-standard, a
league whose size segments abut, a pre-founding year for an expansion league (MLS before 1996), and a
guardrail rescoring between vintages. No publication or acceptance result exists yet.

## Next snapshot

When the Athletics open in Las Vegas (planned 2028) and after the next European league-abroad or
Super League development: refresh `relocations.csv` and `guardrails.csv`, extend `league_sizes.csv`,
and register the result as `sports-franchise-relocation-<through-year>`.
