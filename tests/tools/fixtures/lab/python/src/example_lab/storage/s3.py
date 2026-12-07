"""Deprecated alias of :mod:`data_platform_connectors.object_storage.s3`."""

import sys

from data_platform_connectors.object_storage import s3 as _connectors

sys.modules[__name__] = _connectors
