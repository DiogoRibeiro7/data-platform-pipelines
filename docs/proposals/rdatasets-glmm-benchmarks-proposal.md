> Copied from data-platform-lab at 41d96ff (docs/rdatasets-glmm-benchmarks-proposal.md).

# Clustered binary benchmarks from R packages (toenail, Contraception, cbpp): platform proposal

Status: **external references registered, canonical snapshots and platform ingestion not enabled**.
This proposal defines the intended platform contract for three small clustered binary data sets that are the
standard test cases for generalized linear mixed models: the toenail onychomycosis trial (lme4), the
Bangladesh contraception survey (mlmRev) and the contagious bovine pleuropneumonia herds (lme4). It does not
enable ingestion, curation, PostgreSQL publication or serving.

The registry holds the three sources as external references, `lme4-toenail`, `mlmrev-contraception` and
`lme4-cbpp`, added on branch `source/rdatasets-glmm-benchmarks` of `DiogoRibeiro7/data` at commit `5325ded`
(record the merge commit here once it exists). No bytes are stored in the registry: each record pins the file
by URL, commit and SHA-256, and the consumer downloads and verifies it.

## Why keep them

Any study of estimation in mixed models (integration rules for the marginal likelihood, small-cluster bias,
separation, variance components near zero) needs real clustered data with known awkward features, and these
three span the range: many small clusters with a very large between-cluster variance (toenail), few large
clusters with a small one (Contraception), and binomial counts in very few clusters (cbpp). The first consumer
is `medium-blog/glmm-laplace-vs-quadrature`, which compares the Laplace approximation with adaptive
Gauss-Hermite quadrature on them. Published estimates exist for all three, so they also serve as regression
tests for any new fitting code.

## Sources and pins

All three are CSV conversions made by Rdatasets (Vincent Arel-Bundock), pinned to commit
`1dcc2bf5f955cc1224a3e1307256e1fe86b68dae` of `vincentarelbundock/Rdatasets`.

| Data set | Clusters | Rows | Events | Path | SHA-256 (first 12) |
| --- | --- | --- | --- | --- | --- |
| Toenail trial | 294 patients | 1,908 visits | 408 moderate or severe | `csv/lme4/toenail.csv` | `2d1473449953` |
| Contraception | 60 districts | 1,934 women | 759 users | `csv/mlmRev/Contraception.csv` | `dd76de5f4f1f` |
| CBPP | 15 herds | 56 herd-periods | 99 cases in 842 animal-periods | `csv/lme4/cbpp.csv` | `8919ad586aab` |

### Rights

lme4 and mlmRev are distributed under GPL (>= 2), and the registry records mark redistribution as allowed.
Cite the original studies: De Backer et al. (1998), Journal of the American Academy of Dermatology 38(5,
Suppl. 2), S57-S63; Huq and Cleland (1990), Bangladesh Fertility Survey 1989 (Main Report); Lesnoff et al.
(2004), Preventive Veterinary Medicine 64(1), 27-40. The CSV files were not compared with the `.rda` files of
the packages. That comparison is the next action recorded in each registry record.

### Source characteristics to preserve

Measured on the pinned files. Silver keeps all of them as given.

- **Unbalanced toenail visits.** Patients have 1 to 7 rows (median 7). `time` is the exact month of the visit
  (0 to 18.5), `visit` the scheduled visit number. Keep both. 163 patients never have a moderate or severe
  outcome, 16 always do, 115 change.
- **Text-coded factors.** Toenail `outcome` is `none or mild` or `moderate or severe`, `treatment` is
  `itraconazole` or `terbinafine`. Contraception `use` and `urban` are `Y`/`N`, `livch` is `0`, `1`, `2`, `3+`.
  Keep the labels and add typed indicators.
- **Centred age.** Contraception `age` is centred at the sample mean (range -13.56 to 19.44). It is not age
  in years.
- **District 54 is absent.** Contraception districts are numbered 1 to 61 with no woman in district 54, so
  there are 60 districts. Districts hold 2 to 118 women (median 26).
- **Herds observed in fewer periods.** cbpp herd 8 has one period and herd 2 has three. `size` is the herd size
  at the start of each period, so `incidence` out of `size` is a binomial count. This is the `cbpp` file of
  the lme4 examples, not the extended `cbpp2`.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the established
[registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md) and the
[generic Silver recipes](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/generic-silver-curation.md), which accept comma-separated CSV.

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore, every hash verified before promotion, source commit and lineage retained. |
| Silver | One typed table per data set with the published columns, labels kept and typed indicators added. Natural grain: patient and visit (toenail), woman (Contraception), herd and period (cbpp). Expected rows 1,908, 1,934 and 56. |
| Gold | A cluster summary per data set (cluster id, rows, trials, events, and the response pattern: no events, mixed, all events), which is what studies of integration accuracy and small-cluster bias condition on. |
| Vintage | Dataset ID, registry commit, source hashes and model version. A file taken from a pinned CRAN release instead of Rdatasets is a separate vintage. |

Before enabling any adapter, add bounded fixtures for the text-coded factors, the missing district, the
unbalanced visits and the binomial rows, and verify exact-source replay. No publication or acceptance result
exists yet.
