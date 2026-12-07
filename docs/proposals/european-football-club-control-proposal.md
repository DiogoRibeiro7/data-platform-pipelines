> Copied from data-platform-lab at 41d96ff (docs/european-football-club-control-proposal.md).

# European football club control panel: platform proposal

Status: **canonical source registered; platform ingestion not enabled**.
This proposal defines the intended platform contract for a club-season panel of who controls
Europe's first-division football clubs. It does not enable ingestion, curation, PostgreSQL
publication or serving.

The registry holds the first snapshot as a canonical dataset,
`european-football-club-control-2026-27`, added on branch
`data/european-football-club-control-2026-27` of `DiogoRibeiro7/data` at commit
`34be2dd6c3b4417707b4738b4d4195bc4955ca79` (record the merge commit here once it exists). Unlike
the AMECO and OECD inputs of earlier proposals, the bytes are an author compilation under CC BY 4.0,
so a stored snapshot already exists and redistribution is settled.

## Why keep it

Club ownership changes every transfer window, and the Medium work keeps returning to football
finance: losses, Champions League money, multi-club groups, who rescues whom. The first consumer is
`Medium-Blog/football-owner-of-last-resort`, which uses one season. The panel becomes far more
useful as a series: one snapshot per season makes it possible to measure turnover of controllers,
the time from a loss-making season to a change of control, and the spread of multi-club networks.

## Source

| Property | Selected value |
| --- | --- |
| Registry ID | `european-football-club-control-2026-27` (canonical, CC BY 4.0) |
| File | `raw/clubs.csv`, 114 rows, 16 columns, SHA-256 `16bb039d...0f50d8` |
| Coverage | Premier League, LaLiga, Serie A, Bundesliga, Ligue 1, Liga Portugal; season 2026/27; state at 1 December 2026 |
| Keys | `league`, `club` |
| Provenance | Source URL per row; `evidence` = `verified` (78 rows) or `record` (36 rows) |

Source characteristics the platform must preserve rather than repair:

- `controller_class` and `controller_type` are classification choices documented in the registry
  README; keep them as given and version any reclassification as a new snapshot.
- `control_since` is empty, not zero, for member-controlled and dispersed clubs.
- `owner_country` may hold several codes separated by `;` and uses `ENG` for England.
- `distress_route` is a lower bound (documented cases only); never impute `no` for `unknown`.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical file in the content-addressed BlobStore; verify the hash before promotion; keep registry commit and licence. |
| Silver | One typed row per season, league and club; years as nullable integers; booleans from `yes`/`no`/`unknown` with `unknown` kept. Reject duplicate keys. |
| Gold | Club-season panel across snapshots: controller, class, change-of-control flag against the previous season, route, years under the current controller, multi-club flag. |
| Vintage | Dataset ID, registry commit, file hash, snapshot date; each new season is a new canonical dataset and a new vintage. |

The aggregation the Gold layer must reproduce for one season is section 1 of `analysis.py` in
Medium-Blog `football-owner-of-last-resort`. Before enabling any adapter, add bounded synthetic
fixtures for multi-code nationalities, empty years, promoted and relegated clubs between snapshots,
and a club whose controller changes mid-season. No publication or acceptance result exists yet.

## Next snapshot

At the start of 2027/28: refresh every row, re-verify the `record` rows, add the promoted clubs, keep
relegated clubs in a separate file so changes of control outside the first division are not lost,
and register the result as `european-football-club-control-2027-28`.
