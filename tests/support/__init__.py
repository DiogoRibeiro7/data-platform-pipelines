"""Helpers that several test files share.

In ``data-platform-lab`` some test files import helpers from other test files (for example
``from test_registry_fetch import SECRET, Response``). Here such helpers live in modules of this
package, imported as ``support.<module>``; ``tools/module_map.toml`` maps each lab test module
whose helpers moved (``[test_support]``), so ``tools/extract.py tests`` rewrites those imports.
"""
