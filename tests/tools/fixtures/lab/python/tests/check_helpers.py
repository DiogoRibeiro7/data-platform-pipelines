"""Helpers that other test files import."""

from example_lab.storage.local import LocalBlobStore


def make_store() -> LocalBlobStore:
    return LocalBlobStore(".")
