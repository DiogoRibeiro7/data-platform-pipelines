"""Storage contracts and adapters, re-exported."""

from example_lab.storage.local import BlobStore, LocalBlobStore
from example_lab.storage.s3 import S3BlobStore

__all__ = ["BlobStore", "LocalBlobStore", "S3BlobStore"]
