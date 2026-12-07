"""Deprecated alias of :mod:`data_platform_core.observability.textfile`."""

import sys

import data_platform_core.observability.textfile as _core

sys.modules[__name__] = _core
