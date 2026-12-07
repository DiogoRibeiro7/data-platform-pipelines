"""Rendering helpers."""

from __future__ import annotations

from example_lab.storage.local import BlobStore


def render(*parts: object) -> str:
    return " ".join(str(part) for part in parts)


def summarise(store: BlobStore) -> str:
    return type(store).__name__
