"""Validate the ingestion job reader used by the registry ingestion workflow."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "registry_ingest_inputs.py"


def _module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("registry_ingest_inputs", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _job(tmp_path: Path, **overrides: object) -> Path:
    job = {"schema_version": 1, "registry_commit": "a" * 40, "recipe": "configs/x.recipe.json"}
    job.update(overrides)
    path = tmp_path / "example.job.json"
    path.write_text(json.dumps(job), encoding="utf-8")
    return path


def test_valid_job_is_read(tmp_path: Path) -> None:
    assert _module().read_job(_job(tmp_path))["registry_commit"] == "a" * 40


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema_version": True},
        {"schema_version": 1.0},
        {"schema_version": 2},
        {"registry_commit": "main"},
        {"registry_commit": "A" * 40},
        {"recipe": 3},
    ],
)
def test_invalid_job_is_refused(tmp_path: Path, overrides: dict[str, object]) -> None:
    with pytest.raises(SystemExit):
        _module().read_job(_job(tmp_path, **overrides))


def _catalog(tmp_path: Path, ids: list[str]) -> Path:
    path = tmp_path / "catalog.json"
    path.write_text(
        json.dumps({"schema_version": 1, "datasets": [{"id": name} for name in ids]}),
        encoding="utf-8",
    )
    return path


def test_catalogue_listing_every_folder_is_accepted(tmp_path: Path) -> None:
    items: list[dict[str, object]] = [{"dataset_id": "a"}, {"dataset_id": "a"}, {"dataset_id": "b"}]
    _module().check_catalog(_catalog(tmp_path, ["a", "b"]), items, "c" * 40)


def test_stale_catalogue_names_the_missing_dataset(tmp_path: Path) -> None:
    items: list[dict[str, object]] = [{"dataset_id": "a"}, {"dataset_id": "new-snapshot"}]
    with pytest.raises(SystemExit, match=r"not listed: new-snapshot.*Regenerate registry"):
        _module().check_catalog(_catalog(tmp_path, ["a"]), items, "c" * 40)
