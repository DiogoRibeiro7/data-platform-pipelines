"""Capture the registered NHANES public-use files in a private local object store.

The capture is an observed vintage, not a pre-existing checksum-pinned canonical
handoff. Only the complete set receives an immutable, read-back-verified receipt.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from http.client import HTTPException
from pathlib import Path
from urllib.request import HTTPRedirectHandler, Request, build_opener

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_core.storage.store import BlobStore
from data_platform_pipelines.orchestration.run_guard import guard_local_roots

DATASET = "nhanes-celiac-diet-2009-2014"
REGISTRY_COMMIT = "50609c5a9124e0906dabe060ded8e9096fbda7fa"
PREFIX = f"restricted/{DATASET}"
MAX_FILE_BYTES = 16 * 1024 * 1024
MAX_BATCH_BYTES = 64 * 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")
_BASE = "https://wwwn.cdc.gov/Nchs/Data/Nhanes/Public"
_COLUMNS = {
    "DEMO": (
        "SEQN",
        "RIDAGEYR",
        "RIDSTATR",
        "RIAGENDR",
        "RIDRETH1",
        "WTMEC2YR",
        "SDMVSTRA",
        "SDMVPSU",
    ),
    "MCQ": ("SEQN", "MCQ082", "MCQ086"),
    "TGEMA": ("SEQN", "LBXTTG", "LBXEMA"),
}


@dataclass(frozen=True)
class Source:
    """One exact CDC source URL and its expected structural fields."""

    year: int
    name: str
    extension: str
    columns: tuple[str, ...]

    @property
    def filename(self) -> str:
        return f"{self.name}.{self.extension}"

    @property
    def url(self) -> str:
        return f"{_BASE}/{self.year}/DataFiles/{self.filename}"


def sources() -> tuple[Source, ...]:
    """The nine XPT files and their nine accompanying codebooks."""

    return tuple(
        Source(year, f"{component}_{suffix}", extension, columns)
        for year, suffix in ((2009, "F"), (2011, "G"), (2013, "H"))
        for component, columns in _COLUMNS.items()
        for extension in ("xpt", "htm")
    )


class CaptureError(ValueError):
    """The source or stored vintage did not pass the capture gates."""


class _NoRedirect(HTTPRedirectHandler):
    """Keep downloads bound to the exact registered CDC URL."""

    def redirect_request(
        self,
        req: Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> None:
        return None


def download(source: Source) -> bytes:
    """Download one bounded response; never record response content in logs."""

    request = Request(
        source.url,
        headers={"User-Agent": "data-platform-pipelines/nhanes", "Accept-Encoding": "identity"},
    )
    opener = build_opener(_NoRedirect())
    try:
        with opener.open(request, timeout=60) as response:
            if response.status != 200 or response.geturl() != source.url:
                raise CaptureError(f"{source.filename}: unexpected HTTP response")
            if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                raise CaptureError(f"{source.filename}: unsupported content encoding")
            declared = response.headers.get("Content-Length")
            if declared is not None and not 0 < int(declared) <= MAX_FILE_BYTES:
                raise CaptureError(f"{source.filename}: invalid declared size")
            payload: bytes = response.read(MAX_FILE_BYTES + 1)
            if declared is not None and len(payload) != int(declared):
                raise CaptureError(f"{source.filename}: incomplete response")
    except (OSError, ValueError, HTTPException) as exc:
        raise CaptureError(f"{source.filename}: download failed") from exc
    return payload


def _validate_xpt(source: Source, payload: bytes) -> None:
    """Check the SAS XPORT v5 envelope and numeric field descriptors.

    This is deliberately not a full SAS observation decoder. Row-level key,
    missingness and survey design validation belongs to analytical curation.
    """

    try:
        if len(payload) % 80 or not payload.startswith(
            b"HEADER RECORD*******LIBRARY HEADER RECORD!!!!!!!"
        ):
            raise ValueError("library header")
        if payload[80:104].rstrip() != b"SAS     SAS     SASLIB":
            raise ValueError("library signature")
        if not payload[240:320].startswith(
            b"HEADER RECORD*******MEMBER  HEADER RECORD!!!!!!!"
        ):
            raise ValueError("member header")
        if not payload[320:400].startswith(
            b"HEADER RECORD*******DSCRPTR HEADER RECORD!!!!!!!"
        ):
            raise ValueError("descriptor header")
        if not payload[560:640].startswith(
            b"HEADER RECORD*******NAMESTR HEADER RECORD!!!!!!!"
        ):
            raise ValueError("names header")
        width = int(payload[315:318])
        count = int(payload[614:618])
        if width not in (135, 140) or not 1 <= count <= 1000:
            raise ValueError("descriptor dimensions")
        start = 640
        end = start + count * width
        observation_header = (end + 79) // 80 * 80
        if not payload[observation_header : observation_header + 80].startswith(
            b"HEADER RECORD*******OBS     HEADER RECORD!!!!!!!"
        ):
            raise ValueError("observation header")
        fields: dict[str, int] = {}
        for offset in range(start, end, width):
            descriptor = payload[offset : offset + width]
            name = descriptor[8:16].decode("ascii").strip().upper()
            kind = int.from_bytes(descriptor[0:2], "big")
            if not name or name in fields or kind not in (1, 2):
                raise ValueError("invalid or duplicate field")
            fields[name] = kind
        if any(fields.get(column) != 1 for column in source.columns):
            raise ValueError("required numeric fields")
        if not payload[observation_header + 80 :].strip(b" "):
            raise ValueError("empty observations")
    except ValueError as exc:
        raise CaptureError(f"{source.filename}: invalid XPORT envelope or schema") from exc


def validate(source: Source, payload: bytes) -> None:
    """Reject missing, oversized, HTML-error or structurally wrong source files."""

    if not 0 < len(payload) <= MAX_FILE_BYTES:
        raise CaptureError(f"{source.filename}: invalid byte count")
    if source.extension == "xpt":
        _validate_xpt(source, payload)
    else:
        text = payload.decode("utf-8", errors="replace").upper()
        if "<HTML" not in text or source.name not in text:
            raise CaptureError(f"{source.filename}: missing codebook identity")
        if any(not re.search(rf"\b{column}\b", text) for column in source.columns):
            raise CaptureError(f"{source.filename}: missing codebook variables")


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _key(source: Source, digest: str) -> str:
    return f"{PREFIX}/objects/{digest}/{source.filename}"


def _put_verified(store: BlobStore, key: str, payload: bytes) -> None:
    """Reuse identical objects and refuse corrupt destinations."""

    if not store.exists(key):
        store.put_bytes(key, payload)
    if store.get_bytes(key) != payload:
        raise CaptureError("Stored object failed read-back verification")


def capture(
    store: BlobStore,
    fetch: Callable[[Source], bytes] = download,
) -> str:
    """Capture all 18 sources; return the SHA-256 of the completed receipt.

    Validate all inputs before writing any object. A storage failure can leave
    unreferenced immutable objects but cannot publish a successful receipt.
    The caller must provide an access-controlled store and a single writer.
    """

    rows: list[dict[str, str | int]] = []
    objects: list[tuple[str, bytes]] = []
    total = 0
    for source in sources():
        payload = fetch(source)
        validate(source, payload)
        total += len(payload)
        if total > MAX_BATCH_BYTES:
            raise CaptureError("Capture exceeded total byte budget")
        digest = _digest(payload)
        key = _key(source, digest)
        objects.append((key, payload))
        rows.append(
            {
                "filename": source.filename,
                "url": source.url,
                "bytes": len(payload),
                "sha256": digest,
                "storage_key": key,
            }
        )
    for key, payload in objects:
        _put_verified(store, key, payload)
    receipt = {
        "schema_version": 1,
        "dataset_id": DATASET,
        "registry_commit": REGISTRY_COMMIT,
        "retrieved_at": datetime.now(UTC).isoformat(),
        "validation": "xport-envelope-and-required-fields; codebook-identity-and-fields",
        "files": rows,
    }
    encoded = (json.dumps(receipt, sort_keys=True, indent=2) + "\n").encode("utf-8")
    digest = _digest(encoded)
    _put_verified(store, f"{PREFIX}/receipts/{digest}.json", encoded)
    return digest


def verify(store: BlobStore, receipt_sha256: str) -> None:
    """Verify one exact completed receipt and all objects without network access."""

    if not _SHA256.fullmatch(receipt_sha256):
        raise CaptureError("Expected a lowercase SHA-256 receipt identity")
    encoded = store.get_bytes(f"{PREFIX}/receipts/{receipt_sha256}.json")
    if _digest(encoded) != receipt_sha256:
        raise CaptureError("Receipt checksum mismatch")
    receipt = json.loads(encoded)
    if (
        not isinstance(receipt, dict)
        or receipt.get("schema_version") != 1
        or receipt.get("dataset_id") != DATASET
        or receipt.get("registry_commit") != REGISTRY_COMMIT
    ):
        raise CaptureError("Receipt identity mismatch")
    files = receipt.get("files")
    plan = sources()
    if not isinstance(files, list) or len(files) != len(plan):
        raise CaptureError("Incomplete receipt")
    total = 0
    for source, row in zip(plan, files, strict=True):
        if not isinstance(row, dict):
            raise CaptureError("Invalid receipt entry")
        digest = row.get("sha256")
        size = row.get("bytes")
        if (
            row.get("filename") != source.filename
            or row.get("url") != source.url
            or not isinstance(digest, str)
            or not _SHA256.fullmatch(digest)
            or type(size) is not int
            or not 0 < size <= MAX_FILE_BYTES
            or row.get("storage_key") != _key(source, digest)
        ):
            raise CaptureError("Invalid receipt source or pin")
        payload = store.get_bytes(_key(source, digest))
        if len(payload) != size or _digest(payload) != digest:
            raise CaptureError(f"{source.filename}: stored bytes do not match pin")
        validate(source, payload)
        total += len(payload)
        if total > MAX_BATCH_BYTES:
            raise CaptureError("Receipt exceeded total byte budget")


def _private_root(root: Path) -> Path:
    """Require a dedicated directory outside any Git checkout."""

    path = root.expanduser().resolve()
    if any((parent / ".git").exists() for parent in (path, *path.parents)):
        raise CaptureError("Private storage must be outside Git checkouts")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    # On Windows the operator must enforce private ACLs on the directory.
    if os.name == "posix" and path.stat().st_mode & 0o077:
        raise CaptureError("Private storage must deny group and other access (chmod 700)")
    return path


def main() -> None:
    """Explicit local-only acquisition and offline verification entry point."""

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--acknowledge-data-use", action="store_true", required=True)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--capture", action="store_true")
    modes.add_argument("--verify", metavar="RECEIPT_SHA256")
    args = parser.parse_args()
    try:
        root = _private_root(args.root)
        with guard_local_roots([root]):
            store = LocalBlobStore(root)
            if args.capture:
                receipt = capture(store)
            else:
                receipt = args.verify
                verify(store, receipt)
        print(json.dumps({"status": "verified", "receipt_sha256": receipt, "files": 18}))
    except (OSError, ValueError) as exc:
        # Capture errors have fixed, non-payload diagnostics.
        message = str(exc) if isinstance(exc, CaptureError) else "Private capture failed"
        parser.exit(1, f"{message}\n")


if __name__ == "__main__":
    main()
