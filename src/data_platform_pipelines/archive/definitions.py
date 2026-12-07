"""Static analytical model definitions; these do not assert deployed availability.

The definitions and their unit resolver are data-platform-lakehouse's frozen v1 models
(:mod:`data_platform_lakehouse.archive.models_v1`), which its research archive registers
itself. Registering the same objects again is a no-op. Definitions built here from the GDP and
ONS modules, as the lab builds them, would be equal but other objects, and the archive registry
refuses a second unit resolver for a registered dataset ID. ``tests/test_archive_definitions.py``
builds them that way and checks that they equal these.
"""

from __future__ import annotations

from data_platform_lakehouse.archive.models_v1 import DEFINITIONS as DEFINITIONS
from data_platform_lakehouse.archive.models_v1 import unit as unit
from data_platform_lakehouse.archive.registry import Definition as Definition
from data_platform_lakehouse.archive.registry import register_definitions

ONS = "ons-gross-median-weekly-pay"


def columns(definition: Definition) -> list[dict[str, str | None]]:
    """Return machine-readable names, physical types and unit metadata."""
    return [{"name": name, "type": dtype, "unit": unit(name)} for name, dtype in definition.columns]


def describe_models() -> list[dict[str, object]]:
    """Advertise supported definitions, not proof of any archived deployment."""
    return [
        {
            "dataset_id": item.dataset_id,
            "model_version": 1,
            "layer": item.layer,
            "description": item.description,
            "grain": list(item.grain),
            "columns": columns(item),
            "source_dataset_ids": list(item.sources),
            "year_column": item.year_column,
            "geography_column": item.geography_column,
            "postgres_relation": item.postgres_relation,
            "state": "model_defined",
        }
        for item in sorted(DEFINITIONS.values(), key=lambda value: value.dataset_id)
    ]


def register() -> None:
    """Register these definitions and their units with the archive registry (idempotent)."""
    register_definitions(DEFINITIONS.values(), unit=unit)


register()
