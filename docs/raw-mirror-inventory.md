> Copied from data-platform-lab at 41d96ff (docs/raw-mirror-inventory.md).

# Reconcile the canonical registry and R2 mirror

The registry's mirror job uploads canonical raw and derived bytes to
`sha256/<digest>`. The new read-only audit compares that storage with a
trusted, independent expected inventory rather than trusting the mirror's
own manifest as evidence of completeness. It does not repair or upload
anything and never contacts an upstream data provider.

## Prepare trusted inputs

Use a clean local checkout of the [data registry](https://github.com/DiogoRibeiro7/data)
at a reviewed full commit. Keep the existing registry dependencies installed.
The inventory producer is the registry's own mirror script; it verifies each
local file against its metadata before emitting the exact object identities.
Generate the expected manifest outside the registry checkout:

```bash
cd /path/to/data
COMMIT="$(git rev-parse HEAD)"
test -z "$(git status --porcelain -- datasets scripts/mirror_to_r2.py)" || exit 1
python - "$COMMIT" > /path/to/private-work/expected-mirror.json <<'PY'
import json
import sys
from scripts.mirror_to_r2 import inventory, manifest

print(json.dumps(manifest(inventory(), sys.argv[1]), sort_keys=True))
PY
```

Use `datasets/catalog.json` from that same pinned checkout. Do not copy
`manifests/latest.json` out of R2 as the expected inventory. The audit checks
the explicit commit, all canonical dataset IDs, file paths, sizes and object
keys; it cannot authenticate the trusted checkout or the expected manifest
itself. The producer's complete file list is required to establish coverage.

## Run the audit

Configure the existing mirror's private bucket and read-only credentials as
described in [raw registry mirror](raw-registry-mirror.md). From the installed
platform Python environment:

```bash
data-platform-lab raw-inventory \
  --manifest /path/to/private-work/expected-mirror.json \
  --catalog /path/to/data/datasets/catalog.json \
  --commit "$COMMIT" > /path/to/private-work/mirror-coverage.json
```

Add `--verify-bytes` to stream and hash every distinct expected object whose
listed size matches. This mode reads the entire selected inventory from R2;
use it for explicit integrity audits. It uses bounded memory and does not
populate the research cache.

The report distinguishes:

- `size_matched`: listed with the expected size; checksum not verified.
- `verified`: size and SHA-256 verified by streaming the object.
- `missing`, `size_mismatch`, `checksum_mismatch`, or `read_error`.

Per-dataset coverage includes exact input paths and hashes. Object totals
are deduplicated across datasets, and unreferenced historical objects are
counted but never considered deletion candidates. The report retains the
pinned registry commit and hashes of both expected input documents.
Exit status 0 means every expected object passed the selected audit mode;
2 means the JSON report describes incomplete coverage; 1 means the audit
could not run. In listing-only mode `all_bytes_verified` is false even when
coverage is complete.

A missing object requires investigation and a separate controlled registry
mirror run, not a fallback request from research code. A full live audit
requires operator credentials and is distinct from offline tests. This is
a point-in-time audit, not a guarantee of later object availability.

Use the [generic Silver pipeline](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/generic-silver-curation.md) to curate selected
verified canonical inputs into typed local Parquet artifacts.
