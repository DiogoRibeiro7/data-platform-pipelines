"""The v1 model definitions here are the lakehouse's, and the GDP and ONS code still builds them.

``data_platform_pipelines.archive.definitions`` re-exports data-platform-lakehouse's frozen v1
models (``archive.models_v1``) instead of building its own, so that both register the same
objects: the archive registry refuses a second unit resolver for a registered dataset ID. The
lab builds these definitions from the GDP Silver columns and keys, the GDP source dataset IDs,
the Gold tables of the PostgreSQL publication and the ONS model's fields. That builder is below:
the lab's code (``research/definitions.py`` at the source commit, lines 16-134), with imports
naming the modules here. These tests fail when the GDP or ONS code here drifts from the frozen
definitions, or when the module stops re-exporting them.
"""

from __future__ import annotations

import pytest
from data_platform_lakehouse.archive import models_v1, registry
from data_platform_lakehouse.archive.registry import Definition

from data_platform_pipelines.archive import definitions
from data_platform_pipelines.gdp_resilience.decode import A10, A64, CWON, WDI
from data_platform_pipelines.gdp_resilience.postgres import TABLES
from data_platform_pipelines.gdp_resilience.silver import (
    EUROSTAT_COLUMNS,
    EUROSTAT_KEY,
    WORLD_BANK_COLUMNS,
    WORLD_BANK_KEY,
)

# The lab's builder, unchanged, from here to the end of DEFINITIONS.
ONS = "ons-gross-median-weekly-pay"


def _gdp_gold(name: str, description: str, geography: str, sources: tuple[str, ...]) -> Definition:
    spec = TABLES[name]
    return Definition(
        f"gdp-resilience.{name}",
        "gold",
        description,
        spec.columns,
        spec.keys,
        "year",
        geography,
        sources,
        f"dpl_gdp_v1.{name}",
    )


def _gdp_silver(name: str, source: str, description: str, *, wb: bool) -> Definition:
    return Definition(
        f"gdp-resilience.{name}",
        "silver",
        description,
        WORLD_BANK_COLUMNS if wb else EUROSTAT_COLUMNS,
        tuple((WORLD_BANK_KEY if wb else EUROSTAT_KEY).split(", ")),
        "year",
        "country_iso3" if wb else "geo",
        (source,),
    )


def _ons(
    name: str, fields: str, grain: tuple[str, ...], geography: str, description: str, *, gold: bool
) -> Definition:
    columns = tuple((item.split(":")[0], item.split(":")[1]) for item in fields.split())
    return Definition(
        f"ons-pay.{name}",
        "gold" if gold else "silver",
        description,
        columns,
        grain,
        "pay_year",
        geography,
        (ONS,),
        f"public.ons_pay_{name}" if gold else None,
    )


DEFINITIONS = {
    item.dataset_id: item
    for item in (
        _gdp_gold(
            "country_economy_year",
            "GDP, population, real GDP per capita, growth, sector shares and concentration",
            "country_iso3",
            (WDI,),
        ),
        _gdp_gold(
            "country_wealth_year",
            "Real chained wealth per capita, capital components and GDP growth comparison",
            "country_iso3",
            (CWON, WDI),
        ),
        _gdp_gold(
            "eurostat_sector_year",
            "European industry gross value added, hours worked, sector shares and productivity",
            "geo",
            (A10, A64),
        ),
        _gdp_gold(
            "eurostat_concentration_year",
            "European industry concentration HHI, effective sectors and reconciliation residuals",
            "geo",
            (A10, A64),
        ),
        _gdp_silver(
            "wdi_observations", WDI, "World Bank WDI GDP and population indicators", wb=True
        ),
        _gdp_silver(
            "cwon_observations", CWON, "World Bank comprehensive wealth indicators", wb=True
        ),
        _gdp_silver("nama_10_a10", A10, "Eurostat A10 gross value added observations", wb=False),
        _gdp_silver("nama_10_a10_e", A10, "Eurostat A10 employment and hours", wb=False),
        _gdp_silver("nama_10_a64", A64, "Eurostat A64 industry national accounts", wb=False),
        _gdp_silver("nama_10_a64_e", A64, "Eurostat A64 employment and hours", wb=False),
        _ons(
            "observations",
            """area_code:VARCHAR area_name:VARCHAR geography:VARCHAR reference_date:DATE
            pay_year:INTEGER weekly_pay_gbp:DOUBLE lci_95_gbp:DOUBLE uci_95_gbp:DOUBLE
            status_code:VARCHAR notes:VARCHAR source_sha256:VARCHAR registry_commit:VARCHAR""",
            ("area_code", "reference_date"),
            "area_code",
            "ONS nominal gross median weekly pay, confidence intervals and suppression flags",
            gold=False,
        ),
        _ons(
            "geography_year",
            """geography:VARCHAR pay_year:INTEGER areas_total:BIGINT areas_with_pay:BIGINT
            areas_without_pay:BIGINT min_area_weekly_pay_gbp:DOUBLE
            median_area_weekly_pay_gbp:DOUBLE max_area_weekly_pay_gbp:DOUBLE
            source_sha256:VARCHAR registry_commit:VARCHAR""",
            ("geography", "pay_year"),
            "geography",
            "Unweighted distributions of area-level weekly pay by geography type; not national pay",
            gold=True,
        ),
        _ons(
            "local_authority_yoy",
            """area_code:VARCHAR area_name:VARCHAR reference_date:DATE pay_year:INTEGER
            weekly_pay_gbp:DOUBLE status_code:VARCHAR previous_year:INTEGER
            previous_weekly_pay_gbp:DOUBLE yoy_nominal_pct:DOUBLE
            source_sha256:VARCHAR registry_commit:VARCHAR""",
            ("area_code", "pay_year"),
            "area_code",
            "Local authority nominal weekly pay and adjacent-year percentage changes",
            gold=True,
        ),
    )
}


def test_the_gdp_and_ons_code_builds_the_frozen_definitions() -> None:
    assert len(DEFINITIONS) == 13
    assert list(DEFINITIONS) == list(models_v1.DEFINITIONS)
    assert DEFINITIONS == models_v1.DEFINITIONS


def test_the_module_re_exports_the_lakehouse_s_objects() -> None:
    assert definitions.DEFINITIONS is models_v1.DEFINITIONS
    assert definitions.unit is models_v1.unit
    assert definitions.Definition is Definition
    assert definitions.ONS == ONS


def test_registering_here_and_in_the_lakehouse_is_one_registration() -> None:
    definitions.register()
    models_v1.register()
    registered = registry.definitions()
    for dataset_id, item in models_v1.DEFINITIONS.items():
        assert registered[dataset_id] is item
        assert registry.columns(item) == definitions.columns(item)


def test_built_definitions_with_their_own_unit_resolver_are_refused() -> None:
    """Why the module re-exports: the lab's way, its own resolver, conflicts with the lakehouse."""
    registry.definitions()  # the archive package's loader registers the frozen definitions

    def unit(name: str) -> str | None:
        return models_v1.unit(name)

    with pytest.raises(registry.RegistryError, match="Conflicting model definition"):
        registry.register_definitions(DEFINITIONS.values(), unit=unit)
    for dataset_id, item in models_v1.DEFINITIONS.items():
        assert registry.definitions()[dataset_id] is item
