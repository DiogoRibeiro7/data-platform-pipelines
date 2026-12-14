# Private NHANES source capture

The [external registry record](https://github.com/DiogoRibeiro7/data/tree/50609c5a9124e0906dabe060ded8e9096fbda7fa/external/nhanes-celiac-diet-2009-2014)
identifies the nine NHANES files and their codebooks. They are not approved
canonical registry objects, so the public registry-handoff loader cannot be used.
The first capture uses the shared BlobStore and local single-writer guard;
it does not weaken canonical ingestion's existing trust requirements.

Read the [NCHS Data User Agreement](https://www.cdc.gov/nchs/policy/data-user-agreement.html)
before running. This command is for statistical research with the deidentified
public-use files. No raw records are committed, uploaded as CI artifacts, placed
in a shared catalogue or exposed via the API. No new cloud credentials or
workflow are needed. Do not link the data to identifiable records.

From an updated checkout of this repository, with its locked environment:

```powershell
poetry install
poetry run python -m data_platform_pipelines.registry.nhanes_capture --root "$HOME/private-research-data/nhanes" --acknowledge-data-use --capture
```

The root must be outside Git and must be access-controlled by the operator.
On POSIX the root must have mode 700; on Windows, set a private ACL before
execution. Do not choose a synchronized, publicly served or shared directory.

The command returns the receipt SHA-256, which can be passed to:

```powershell
poetry run python -m data_platform_pipelines.registry.nhanes_capture --root "$HOME/private-research-data/nhanes" --acknowledge-data-use --verify <receipt-sha256>
```

Verification is offline. The receipt records the registry commit, capture time,
source URLs, sizes, digests and storage keys. Originals are retained unchanged
under restricted/nhanes-celiac-diet-2009-2014/objects; the receipt is stored by
digest in the same private namespace. The source URLs are fixed to CDC HTTPS;
redirects, wrong formats, missing required fields, incomplete bodies and
oversized inputs fail closed. No receipt is published until all eighteen
inputs have passed and their stored bytes have been read back. Existing
objects are reused only if their bytes match; corrupt objects are not replaced.
A failed storage write can leave unreferenced objects, but no success receipt.
A new capture observes a new receipt; verify an existing receipt to avoid
contacting the upstream source again.

The XPT validation is structural, not a statistical acceptance test: it
checks the v5 envelope, required numeric fields and nonempty observation data.
Full decoding, SEQN uniqueness, cross-file joins, eligibility, missingness and
the survey design must be checked by the analytical consumer before computing
prevalence. The initial capture creates observed hashes, not publisher-attested
checksums. Nothing is published or promoted to canonical status. Run the
synthetic offline tests with `poetry run pytest tests/test_nhanes_capture.py`.
