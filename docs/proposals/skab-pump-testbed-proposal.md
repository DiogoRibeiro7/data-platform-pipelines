> Copied from data-platform-lab at 41d96ff (docs/skab-pump-testbed-proposal.md).

# SKAB pump testbed sensors: canonical source proposal

Status: **blocked on canonical registry promotion and a trusted handoff**.
This proposal selects a real multivariate sensor source and defines the intended consumer
contract for second-by-second pump telemetry with labelled anomalies; it does not enable
SKAB ingestion, curation, PostgreSQL publication or serving.

The registry has an [external-reference record][registry-record],
`skab-skoltech-anomaly-benchmark-v0-9`, added on branch `source/skab-skoltech-anomaly-benchmark`
of `DiogoRibeiro7/data` (record the merge commit here once it exists). It has
`storage: authoritative-upstream` and `redistribution: allowed` under GPL-3.0 terms. There is
no canonical SKAB dataset or handoff, so no registry commit can yet be supplied as a source pin.

## Why this source

The platform's sensor demo uses synthetic readings. SKAB is a small (4.3 MB), public,
checksummed record of a real machine: eight sensors on a water-circulation loop driven by a
centrifugal pump, at 1 Hz, with anomalies induced deliberately and labelled. It exercises the
parts of a sensor pipeline the synthetic demo cannot: real noise, drift, start-up transients,
several operating points, and labels that arrive as intervals.

## Proposed source

Proposed registry ID for a future canonical snapshot: `skab-v0-9-pump-sensors`
(not yet registered). Publisher: Iurii D. Katser and Vyacheslav O. Kozitsin (Skoltech).

| Property | Selected value |
| --- | --- |
| Coverage | 35 runs, 46,806 seconds, recorded on 2020-02-08, 2020-03-01 and 2020-03-09 |
| Sensors | Accelerometer1RMS, Accelerometer2RMS (g), Current (A), Pressure (bar), Temperature (motor body, °C), Thermocouple (fluid, °C), Voltage (V), Volume Flow RateRMS (L/min) |
| Labels | `anomaly` and `changepoint` (0/1) in the 34 runs with an anomaly; none in `anomaly-free.csv` |
| Anomaly families | inlet valve (16 runs), outlet valve (4), leak or addition (4), rotor imbalance (5), water added (2), cavitation (2), warm water (1) |
| Format | Semicolon-separated CSV, one file per run, `datetime` in local time without zone |
| Collection | `waico/SKAB` at commit `b2c0d46c2971dcbfe71e26087b6d231998bb91c2`, `data/` |

### Existing pins

`medium-blog/pca-monitoring-pumps` downloads the 35 files at that commit and checks a SHA-256
per file (`pca-monitoring-pumps/digests.txt`). Those hashes identify the bytes exactly and can
be reused as the source identity of a canonical snapshot. No copy is stored anywhere yet.

### Rights and interpretation

The data sit in a repository licensed GPL-3.0, so redistributed copies must carry those terms;
registry review should confirm this before any canonical snapshot. Cite Katser and Kozitsin
(2020), doi:10.34740/KAGGLE/DSV/1693952.

Source characteristics the platform must preserve rather than repair:

- **Three operating points.** The three days ran the loop at median flows of about 126, 77 and
  32 L/min, with matching differences in current, vibration and temperatures. The source does
  not record the setpoint. Keep the recording date, and derive the operating point as a separate,
  documented column; never normalise sensors across days in Silver.
- **Start-up transients.** Some runs start while the loop is still reaching its operating point
  (for example `other/13`, whose flow rises from about 17 to 120 L/min in its first minutes).
  These seconds are labelled normal; keep them and flag them rather than dropping them.
- **Drift within a day.** Motor and fluid temperatures drift through each day; do not detrend.
- **Labels are intervals.** The anomaly label marks the period around each intervention, not
  each abnormal reading. Keep run, label and changepoint as given.
- **Timestamps.** Local time without zone, nominally one row per second, with no duplicate
  timestamps but gaps in every run: 2,549 steps longer than one second across the 35 files, the
  longest 247 seconds. Do not resample or fill.

## Registry promotion requested

Prepare a separately reviewed change in `DiogoRibeiro7/data`; this platform PR makes no
upstream changes.

1. Confirm redistribution under GPL-3.0 and update the record.
2. Acquire the 35 files at the pinned commit once, store them under `raw/`, and keep the
   SHA-256 values from `pca-monitoring-pumps/digests.txt` as their identity.
3. Add canonical `README.md` and schema-valid `metadata.yaml` under
   `datasets/skab-v0-9-pump-sensors/`.
4. Register this platform as a consumer against an exact reviewed implementation commit.
5. After merge, record the full registry commit and generate the v1 handoff with
   `--verify-local` and `--verify-checkout`.

There is currently no canonical commit, handoff hash or platform model version to fill in.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the
established [registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md).

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical CSVs in the content-addressed BlobStore; verify every hash before promotion; retain source and licence lineage. |
| Silver | One typed row per run and second: run ID, family, recording date, timestamp, the eight sensors as floats, `anomaly`, `changepoint`. Reject duplicate timestamps within a run and unknown columns; keep gaps. |
| Gold | Per run: operating point (derived from the date), healthy segment boundary (first labelled second), start-up flag; per operating point: healthy means and standard deviations, for downstream monitors that condition on the operating point. |
| Vintage | Dataset ID, registry commit, source hashes and model version; a later SKAB release (the project announces v1.0) is a separate vintage. |

Before enabling any adapter, add bounded fixtures for duplicate timestamps, a missing column,
semicolon parsing, start-up transients and label intervals, and verify exact-source replay. No
SKAB publication or acceptance result exists yet.

[registry-record]: https://github.com/DiogoRibeiro7/data/tree/source/skab-skoltech-anomaly-benchmark/external/skab-skoltech-anomaly-benchmark-v0-9
