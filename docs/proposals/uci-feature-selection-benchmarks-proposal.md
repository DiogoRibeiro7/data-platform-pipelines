> Copied from data-platform-lab at 41d96ff (docs/uci-feature-selection-benchmarks-proposal.md).

# UCI feature-selection benchmarks (SECOM, Sonar, Spambase, Ionosphere): platform proposal

Status: **external references registered, canonical snapshots and platform ingestion not enabled**.
This proposal defines the intended platform contract for four small public classification datasets that
are used together to compare feature-selection and model-selection methods: SECOM, Connectionist Bench
(Sonar, Mines vs. Rocks), Spambase and Ionosphere, all from the UCI Machine Learning Repository. It does not
enable ingestion, curation, PostgreSQL publication or serving.

The registry holds the four sources as external references, `uci-secom`, `uci-sonar-mines-rocks`,
`uci-spambase` and `uci-ionosphere`, added on branch `source/uci-feature-selection-benchmarks` of
`DiogoRibeiro7/data` at commit `80f0269` (record the merge commit here once it exists). No bytes are stored
in the registry: each record pins the files by URL, commit and SHA-256, and the consumer downloads and
verifies them.

## Why keep them

These are the standard small benchmarks for wrapper, filter and embedded feature selection, and they cover
the situations that matter for it: SECOM has several hundred sensors, heavy missingness and a rare failure
class, Sonar has more features than validation rows at any reasonable split, Spambase is large enough for a
precise validation score, and Ionosphere is small with a strong signal. SECOM already has two consumers
(`medium-blog/statistical-process-control` and `medium-blog/simulated-annealing-feature-selection`), and
any later article on selection bias, model selection, imbalance or cross-validation can reuse all four
with no new acquisition. A shared, typed copy removes four separate loaders with their own parsing rules.

## Sources and pins

| Dataset | Rows | Columns | Class 1 | Pinned source | SHA-256 (first 12) |
| --- | --- | --- | --- | --- | --- |
| SECOM | 1,567 | 590 measurements, plus label and timestamp in a separate file | 104 failures | `Aylin1/SECOM_Project` at `c6e3cc0a06b60155aafb6c06bb7cb39b7cf96d14`, `data/secom.data` and `data/secom_labels.data` (mirror: `halinh1512/Predictive-Model-Semiconductor-SECOM` at `a4aff0133c2e2dce5311721fdb3874f7c3b956ba`) | `4503bdb42e63`, `2fb2e8b5dfe7` |
| Sonar | 208 | 60 (`A1` to `A60`) | 97 | PMLB `EpistasisLab/pmlb` at `7c1f4bdc00136dc2e55c87fa6b8ba6e8af6d1a68`, `datasets/sonar/sonar.tsv.gz` (Git LFS object) | `64378cabaecd` |
| Spambase | 4,601 | 57 (`0` to `56`) | 1,813 spam | PMLB, same commit, `datasets/spambase/spambase.tsv.gz` | `735e8d43f7ee` |
| Ionosphere | 351 | 34 (`0` to `33`) | 225 good | PMLB, same commit, `datasets/ionosphere/ionosphere.tsv.gz` | `adb6fc877404` |

The full digests are in the registry records and in `simulated-annealing-feature-selection/analysis.py` of
Medium-Blog. Sonar, Spambase and Ionosphere are read from PMLB's tab-separated copies (Romano et al. 2022,
doi:10.1093/bioinformatics/btab727), which code the class as `target` 0/1. The UCI site and OpenML were not
reachable when the companion was built, which is why the SECOM files come from pinned GitHub copies of the
UCI files. A canonical snapshot should compare them with the UCI distribution before promotion.

### Rights

All four are distributed by UCI under CC BY 4.0. Cite McCann and Johnston (2008), doi:10.24432/C54305;
Sejnowski and Gorman (1988), doi:10.24432/C5T01Q; Hopkins, Reeber, Forman and Suermondt (1999),
doi:10.24432/C53G6X; Sigillito, Wing, Hutton and Baker (1989), doi:10.24432/C5W01B. Registry review should
confirm that a canonical snapshot may store the bytes with that attribution before any promotion.

### Source characteristics to preserve

Measured on the pinned files. Silver keeps all of them as given; any filtering belongs to the article.

- **SECOM missing values.** 4.54% of all cells are `NaN`, 538 of 590 columns have at least one, and 28
  columns are more than half missing. Keep `NaN` as null. Do not impute in Silver.
- **SECOM constant columns.** 116 columns are constant where observed. Keep them, so that column positions
  stay those of the source (`sensor_1` to `sensor_590`).
- **SECOM labels and time.** The label file holds `-1` (pass) or `1` (fail) and a timestamp,
  `DD/MM/YYYY HH:MM:SS`, local time without zone, from 19 July 2008 to 17 October 2008. Rows are in time
  order and 1,534 of the 1,567 timestamps are distinct. Keep the timestamp: it is what allows time-ordered
  splits, which a study of a production line may need.
- **PMLB class coding.** `target` is 0/1. In Sonar, class 1 has 97 rows, the count of rock returns in the
  UCI file. In Ionosphere it has 225 rows, the count of good returns. Keep PMLB's coding and record the
  mapping as metadata, not as a relabelling.
- **Duplicates and constants elsewhere.** Spambase has 394 rows that duplicate another row, Ionosphere has
  one, and Ionosphere's column `1` is constant (0 in every row). Keep them.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the established
[registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md) and the declarative
[generic Silver recipes](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/generic-silver-curation.md), which accept gzip CSV but not tab-separated or
whitespace-separated files, so the PMLB and SECOM inputs need either a canonical CSV conversion in the
registry or a new reader in the recipe format.

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore, every hash verified before promotion, source commit and licence lineage retained. |
| Silver | One table per dataset with a row index, the features as nullable doubles under their source names, the class as given (`-1`/`1` for SECOM, `0`/`1` for PMLB) and, for SECOM, the timestamp as a naive local timestamp. Natural grain: row index. Expected row counts 1,567, 208, 4,601 and 351. |
| Gold | None. Splits, imputation, scaling and selection are article choices and stay in the research companions. |
| Vintage | Dataset ID, registry commit, source hashes and model version. A different PMLB commit, or the UCI files themselves, is a separate vintage. |

Before enabling any adapter, add bounded fixtures for `NaN` tokens in whitespace-separated SECOM rows, the
quoted timestamp in the label file, gzip TSV parsing and a header mismatch, and verify exact-source replay.
No publication or acceptance result exists yet.
