> Copied from data-platform-lab at 41d96ff (docs/structural-break-benchmark-proposal.md).

# Structural-break forecasting benchmark: canonical source proposal

Status: **blocked on the registry merge and a trusted handoff**.
This proposal defines the intended platform contract for a simulated time-series benchmark with
known breaks. It does not enable ingestion, curation, PostgreSQL publication or serving.

The data registry holds the benchmark as the canonical dataset
`structural-break-ar1-benchmark-2026`, added on branch `data/structural-break-ar1-benchmark-2026`
of `DiogoRibeiro7/data` at commit `a5b54f5846ddb2e5995530ce36744d0d7930e084`, with the
Medium-Blog consumer registered at `7776a02fee056f2750460c867dac8d9879c0761b` (record the merge
commit here once it exists). Until that branch is merged, no registry commit on `main` can be
supplied as a source pin for a handoff.

## Why keep it

Forecast evaluation, break tests and change-point detection keep coming back in the Medium work,
and real series never say where the breaks are. A benchmark with ground truth lets every later
method be scored against the process that generated the data. The first consumer is
`Medium-Blog/research-in-data-science`, which uses it to study how breaks change the reliability
of six common one-step forecasting methods. Change-point and backward-evaluation work are the
expected next consumers.

## Source

| Property | Value |
| --- | --- |
| Registry ID | `structural-break-ar1-benchmark-2026` (canonical, CC BY 4.0, author-generated) |
| Files | `raw/structural_break_benchmark_series.csv` (1,300 rows x 303 columns, 4,491,761 bytes, SHA-256 `2710d053...bfc02a2`); `raw/structural_break_benchmark_scenarios.csv` (13 rows x 14 columns, 1,245 bytes, SHA-256 `43e9fbbc...cf0108e`) |
| Process | y_t = mu_t + u_t, u_t = phi_t u_{t-1} + sigma_t e_t, Gaussian e_t; phi = 0.6 and sigma = 1 before any break |
| Scenarios | no break; level shift 0.5, 1 or 2 at index 120, 220 or 270; sigma doubling at 220 or 270; phi from 0.6 to 0.9 at 220 |
| Generator | `research-in-data-science/generate_data.py`, Medium-Blog commit `182f1458ef9ed2acddb5591ee1dd4c3af6d40f6e`, numpy 2.5.3, SeedSequence entropy 20261201 |

Source characteristics the platform must preserve rather than repair:

- The series file is wide (one row per series, `y_000` to `y_300`); the long form is a Silver
  transformation, not a change to the raw bytes.
- Values are rounded to 8 decimals by the generator. Do not re-round or re-simulate: the bytes,
  not the generator, are the canonical object. The generator is the provenance; the companion's
  `generate_data.py --check` proves they agree.
- `break_index` is the first observation of the new regime; empty for the no-break scenario.
  `level_shift`, `sigma_after` and `phi_after` are empty when they do not apply.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Both files in the content-addressed BlobStore; verify every hash before promotion; keep dataset ID, registry commit and licence. |
| Silver | Long table: scenario, replication, t, y (float64), with a primary key on (scenario, replication, t); scenario table with typed ground truth. Reject rows whose scenario is missing from the scenario table. |
| Gold | Per series: the true regime at every t (mu_t, phi_t, sigma_t) and the oracle one-step forecast mu_{t+1} + phi_{t+1}(y_t - mu_t), so that consumers score methods without re-implementing the process. |
| Vintage | Dataset ID, exact registry commit, file hashes; a regenerated benchmark with other parameters is a new dataset, never a new vintage of this one. |

The Gold derivation must reproduce `breaks_core.Scenario.paths` and `breaks_core.oracle` in
Medium-Blog `research-in-data-science`. Before enabling any adapter, add bounded fixtures for
the wide-to-long reshape, empty ground-truth fields and the oracle at the break index. No
publication or acceptance result exists yet.
