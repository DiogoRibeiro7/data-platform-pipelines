"""Deprecated alias of :mod:`data_platform_core.arguments`."""

import sys

import data_platform_core.arguments as _core
from data_platform_core.arguments import ArgumentError as ArgumentError
from data_platform_core.arguments import SafeParser as SafeParser

sys.modules[__name__] = _core
