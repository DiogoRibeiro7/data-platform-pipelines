> Copied from data-platform-lab at 41d96ff (docs/raw-registry-mirror.md).

# Reuse raw registry files from R2

The canonical [data registry](https://github.com/DiogoRibeiro7/data) mirrors
its approved files into a private R2 bucket using `sha256/<digest>` keys.
The platform's raw resolver reads those existing objects without creating a
second copy in cloud storage. Use a trusted SHA-256 and exact byte count from
a canonical handoff or reviewed consumer contract. A digest alone does not
establish licensing or provenance; keep the original source contract.

The raw resolver is separate from the curated Parquet catalogue. It does not
call the upstream source or GitHub, discover new versions, upload objects,
or transform data. A cache miss with no mirror, a missing mirror object,
a size mismatch or corrupt bytes fails closed.

## CLI

Configure the `raw-mirror-read` role ([configuration](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/configuration.md)) in
`.env.r2` or the process environment: `DPL_MIRROR_BUCKET` (the registry
mirror, `example-mirror-bucket`), `DPL_MIRROR_ENDPOINT` (or `R2_ACCOUNT_ID`),
and an Object Read token scoped to that bucket as `DPL_MIRROR_ACCESS_KEY_ID`
and `DPL_MIRROR_SECRET_ACCESS_KEY`. These are independent of the curated
archive settings. For compatibility, a process-level `AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY` pair is still accepted when the mirror pair is unset.
Check the role without printing values:
`poetry run data-platform-lab config check --role raw-mirror-read`.
Never commit credentials.

```bash
poetry run data-platform-lab raw-data \
  --backend r2 --sha256 "$FILE_SHA256" --size-bytes "$FILE_BYTES"

poetry run data-platform-lab raw-data \
  --backend offline --sha256 "$FILE_SHA256" --size-bytes "$FILE_BYTES"
```

The default shared cache is `~/.cache/dpl/raw`; select another private
directory with `--cache-root`. The output is JSON containing the verified
path, digest, byte count, mirror key and transport. Remote credentials are
not read or required on cache hits, even when R2 is selected. Cache files are
verified on every resolution, and new objects are streamed in bounded
chunks and published only after verification. Use a filesystem that supports
hard links. Corrupt cached files are not automatically replaced; investigate
and remove the affected cache entry explicitly before retrying.

## Python API

```python
from pathlib import Path

from data_platform_lab.research.raw import RawPin, RawResolver

# The pin comes from a reviewed canonical registry file record.
pin = RawPin(sha256=trusted_sha256, size_bytes=trusted_size_bytes)
result = RawResolver(Path.home() / ".cache/dpl/raw").resolve(pin)
print(result.path)
```

To enable a mirror in Python, pass a lazy factory returning the existing
`S3BlobStore` configured with the mirror bucket, no key prefix and read-only
credentials. The CLI provides the same setup. Existing cached files do not
construct the client.

## Resolve existing research contracts as a batch

The current Medium-Blog `data_sources/*.json` canonical v1 file-list
contracts already pin the registry commit, source URL, byte count and hash.
Use them directly, without changing article code or creating another contract:

```bash
data-platform-lab raw-data --backend r2 \
  --workspace /path/to/Medium-Blog \
  --contract /path/to/Medium-Blog/data_sources/ec-cohesion-absorption-2026-12-01.json \
  --contract /path/to/Medium-Blog/data_sources/eurostat-rrf-government-flows-2026-12-01.json
```

Repeat with `--backend offline` to reproduce the same inputs without network
access. Multiple contracts may share the same content hash; only a cache miss
contacts the mirror. The destination is each contract's `target` joined to
the file's local `path`, relative to the explicit workspace. Registry URLs
are checked for consistency with the pinned commit and dataset, never fetched.
Local filenames may differ from registry filenames.

The batch validates all contracts, destinations, collisions and existing
files before fetching anything. Existing correct files are reused; conflicting
or corrupt files fail without overwrite. Each newly materialized file is a
verified independent copy, so changing an analysis file cannot corrupt the
shared cache. A failed batch may leave previously verified files in place;
the JSON success report is emitted only after all selected files are verified.
It records the contract SHA-256, registry commit, source path, local path,
size, hash and transport. Workspace reuse does not populate the shared cache.

Only canonical multi-file v1 contracts with exact sizes and hashes are
supported. External sources and older single-file contracts without the
required pins must be reviewed or upgraded separately. Use trusted contracts,
a private cache and a trusted workspace; no storage or provider writes occur.
Use the [read-only inventory audit](raw-mirror-inventory.md) to reconcile
all canonical inputs against the mirror. Curated publication and migrating
actual research consumers remain separate work.
