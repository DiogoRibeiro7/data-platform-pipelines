"""Offline NHANES capture tests using synthetic envelopes, not health records."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_pipelines.registry.nhanes_capture import (
    PREFIX,
    CaptureError,
    Source,
    capture,
    sources,
    validate,
    verify,
)


def _record(prefix: bytes) -> bytes:
    return prefix.ljust(80, b" ")


def _fixture(source: Source) -> bytes:
    """Construct a minimal synthetic envelope with the expected numeric fields."""

    if source.extension == "htm":
        return f"<html>{source.name} {' '.join(source.columns)}</html>".encode()
    member = bytearray(_record(b"HEADER RECORD*******MEMBER  HEADER RECORD!!!!!!!"))
    member[75:78] = b"140"
    names = bytearray(_record(b"HEADER RECORD*******NAMESTR HEADER RECORD!!!!!!!"))
    names[54:58] = f"{len(source.columns):04d}".encode()
    descriptors = bytearray()
    for column in source.columns:
        field = bytearray(140)
        field[0:2] = b"\x00\x01"
        field[8:16] = column.encode().ljust(8, b" ")
        descriptors.extend(field)
    descriptors.extend(b" " * (-len(descriptors) % 80))
    return (
        _record(b"HEADER RECORD*******LIBRARY HEADER RECORD!!!!!!!")
        + _record(b"SAS     SAS     SASLIB")
        + _record(b"")
        + member
        + _record(b"HEADER RECORD*******DSCRPTR HEADER RECORD!!!!!!!")
        + _record(b"")
        + _record(b"")
        + names
        + descriptors
        + _record(b"HEADER RECORD*******OBS     HEADER RECORD!!!!!!!")
        + _record(b"synthetic nonempty payload")
    )


def test_registered_source_set() -> None:
    plan = sources()
    assert len(plan) == 18
    assert len({source.url for source in plan}) == 18
    assert sum(source.extension == "xpt" for source in plan) == 9
    for source in plan:
        validate(source, _fixture(source))


def test_capture_and_offline_verification(tmp_path: Path) -> None:
    store = LocalBlobStore(tmp_path)
    digest = capture(store, _fixture)
    verify(store, digest)
    assert len(store.list_objects(f"{PREFIX}/objects")) == 18
    assert len(store.list_objects(f"{PREFIX}/receipts")) == 1
    second = capture(store, _fixture)
    verify(store, second)
    assert len(store.list_objects(f"{PREFIX}/objects")) == 18


def test_incomplete_capture_publishes_nothing(tmp_path: Path) -> None:
    store = LocalBlobStore(tmp_path)

    def fetch(source: Source) -> bytes:
        if source.filename == "TGEMA_H.xpt":
            return b"<html>not an XPT file</html>"
        return _fixture(source)

    with pytest.raises(CaptureError, match="invalid XPORT"):
        capture(store, fetch)
    assert not store.list_objects()


def test_corrupt_storage_is_not_replaced(tmp_path: Path) -> None:
    store = LocalBlobStore(tmp_path)
    digest = capture(store, _fixture)
    key = store.list_objects(f"{PREFIX}/objects")[0].key
    store.put_bytes(key, b"corrupt")
    with pytest.raises(CaptureError, match="stored bytes"):
        verify(store, digest)
    with pytest.raises(CaptureError, match="read-back"):
        capture(store, _fixture)
    assert store.get_bytes(key) == b"corrupt"
    assert len(store.list_objects(f"{PREFIX}/receipts")) == 1


def test_wrong_codebook_and_missing_columns() -> None:
    source = next(item for item in sources() if item.filename == "MCQ_F.htm")
    with pytest.raises(CaptureError, match="missing codebook variables"):
        validate(source, b"<html>MCQ_F SEQN</html>")
