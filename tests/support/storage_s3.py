"""The in-memory S3 client of the lab's ``test_storage_s3``, for the ONS S3 storage tests.

Each definition is the lab's, unchanged.
"""

from __future__ import annotations

from io import BytesIO
from typing import Any


class FakeS3Error(Exception):
    """Minimal botocore-style exception for adapter tests."""

    def __init__(self, code: str, status: int) -> None:
        super().__init__(code)
        self.response = {
            "Error": {"Code": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }


class FakeS3Client:
    """In-memory S3 client implementing the calls used by S3BlobStore."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.list_calls: list[dict[str, object]] = []

    def put_object(self, **kwargs: object) -> dict[str, object]:
        bucket = str(kwargs["Bucket"])
        key = str(kwargs["Key"])
        body = kwargs["Body"]
        assert isinstance(body, bytes)
        self.objects[(bucket, key)] = body
        return {}

    def get_object(self, **kwargs: object) -> dict[str, object]:
        object_key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if object_key not in self.objects:
            raise FakeS3Error("NoSuchKey", 404)
        return {
            "Body": BytesIO(self.objects[object_key]),
            "ContentLength": len(self.objects[object_key]),
        }

    def head_object(self, **kwargs: object) -> dict[str, object]:
        object_key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if object_key not in self.objects:
            raise FakeS3Error("NotFound", 404)
        return {"ContentLength": len(self.objects[object_key])}

    def list_objects_v2(self, **kwargs: object) -> dict[str, Any]:
        self.list_calls.append(dict(kwargs))
        bucket = str(kwargs["Bucket"])
        prefix = str(kwargs["Prefix"])
        keys = sorted(
            key
            for (stored_bucket, key) in self.objects
            if stored_bucket == bucket and key.startswith(prefix)
        )
        start = 1 if kwargs.get("ContinuationToken") == "page-2" else 0
        page = keys[start : start + 1]
        truncated = start + 1 < len(keys)
        return {
            "Contents": [{"Key": key, "Size": len(self.objects[(bucket, key)])} for key in page],
            "IsTruncated": truncated,
            "NextContinuationToken": "page-2" if truncated else None,
        }
