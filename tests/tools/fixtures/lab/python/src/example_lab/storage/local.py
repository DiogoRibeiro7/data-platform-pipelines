"""Deprecated alias of :mod:`data_platform_connectors.object_storage.local`."""

import sys

import data_platform_connectors.object_storage.local as _connectors

sys.modules[__name__] = _connectors
