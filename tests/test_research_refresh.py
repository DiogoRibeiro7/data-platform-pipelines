"""Exercise central refresh publication, exact replay and failure boundaries."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.roles import StorageRole, resolve_object_store
from data_platform_lakehouse.archive.catalogue import (
    ARTIFACT_PREFIX,
    ResearchDataError,
    canonical,
    sha256,
)
from data_platform_lakehouse.raw.mirror import RawResolver
from support.generic_archive import _batch

from data_platform_pipelines.research_refresh.cli import main
from data_platform_pipelines.research_refresh.refresh import read_job, refresh, verify_refresh

pytest.importorskip("duckdb")


def _job(root: Path) -> Path:
    arguments = _batch(root)
    values = dict(zip(arguments[::2], arguments[1::2], strict=True))
    document: dict[str, object] = {
        "schema_version": 1,
        "registry_commit": values["--registry-commit"],
    }
    for field, argument in (
        ("inventory", "--inventory-manifest"),
        ("catalog", "--registry-catalog"),
        ("recipe", "--recipe"),
    ):
        path = Path(values[argument])
        document[field] = {"path": path.name, "sha256": sha256(path.read_bytes())}
    path = root / "refresh.json"
    path.write_bytes(canonical(document))
    return path


def test_publish_verify_and_reuse_without_raw_access(tmp_path: Path) -> None:
    job = read_job(_job(tmp_path))
    archive = LocalBlobStore(tmp_path / "archive")
    resolver = RawResolver(tmp_path / "cache")
    work = tmp_path / "work"
    first = refresh(job, resolver, archive, work)
    assert first["status"] == "published"
    assert archive.exists(job.key)
    assert verify_refresh(job, archive)["catalog_sha256"] == first["catalog_sha256"]
    with patch(
        "data_platform_pipelines.research_refresh.refresh.curate",
        side_effect=AssertionError("unexpected repeated curation"),
    ):
        reused = refresh(job, RawResolver(tmp_path / "empty-cache"), archive, work)
    assert reused["status"] == "reused"
    assert reused["catalog_sha256"] == first["catalog_sha256"]
    assert not (tmp_path / "empty-cache").exists()
    assert list(work.iterdir()) == []


def test_archive_corruption_never_triggers_republication(tmp_path: Path) -> None:
    job = read_job(_job(tmp_path))
    archive = LocalBlobStore(tmp_path / "archive")
    resolver = RawResolver(tmp_path / "cache")
    work = tmp_path / "work"
    refresh(job, resolver, archive, work)
    (artifact,) = archive.list_objects(ARTIFACT_PREFIX)
    archive.put_bytes(artifact.key, b"wrong bytes")
    with (
        patch(
            "data_platform_pipelines.research_refresh.refresh.curate",
            side_effect=AssertionError("unexpected repair"),
        ),
        pytest.raises(ResearchDataError, match="failed refresh verification"),
    ):
        refresh(job, resolver, archive, work)
    assert archive.get_bytes(artifact.key) == b"wrong bytes"


def test_invalid_input_pin_fails_before_storage(tmp_path: Path) -> None:
    path = _job(tmp_path)
    job = read_job(path)
    job.recipe.write_bytes(job.recipe.read_bytes() + b"\n")
    with pytest.raises(ResearchDataError, match="reviewed digest"):
        read_job(path)
    with patch("data_platform_pipelines.research_refresh.cli._store") as store:
        with pytest.raises(SystemExit) as exc:
            main(
                [
                    "apply",
                    "--job",
                    str(path),
                    "--archive-backend",
                    "local",
                    "--archive-root",
                    str(tmp_path / "archive"),
                    "--work-root",
                    str(tmp_path / "work"),
                ]
            )
        assert exc.value.code == 1
        store.assert_not_called()


def test_plan_and_verify_without_mirror_credentials(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _job(tmp_path)
    with patch("data_platform_pipelines.research_refresh.cli._store") as store:
        main(["plan", "--job", str(path)], environ={})
        store.assert_not_called()
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "planned"
    assert report["writes"] is False
    options = [
        "--job",
        str(path),
        "--archive-backend",
        "local",
        "--archive-root",
        str(tmp_path / "archive"),
        "--cache-root",
        str(tmp_path / "cache"),
    ]
    mirror_path = "data_platform_pipelines.research_refresh.cli.open_registry_mirror"
    with patch(mirror_path) as mirror:
        main(["apply", *options, "--work-root", str(tmp_path / "work")], environ={})
        assert json.loads(capsys.readouterr().out)["status"] == "published"
        main(["verify", *options, "--raw-backend", "r2"], environ={})
        assert json.loads(capsys.readouterr().out)["status"] == "verified"
        mirror.assert_not_called()


def test_credential_namespaces_are_independent() -> None:
    mirror_key, curated_key = "a" * 32, "b" * 32
    endpoint = "https://" + "c" * 32 + ".r2.cloudflarestorage.com"
    env = {
        "AWS_ACCESS_KEY_ID": "d" * 32,
        "AWS_SECRET_ACCESS_KEY": "d" * 64,
        "DPL_MIRROR_BUCKET": "registry-mirror",
        "DPL_MIRROR_ENDPOINT": endpoint,
        "DPL_MIRROR_ACCESS_KEY_ID": mirror_key,
        "DPL_MIRROR_SECRET_ACCESS_KEY": "a" * 64,
        "DPL_CURATED_BUCKET": "curated-archive",
        "DPL_CURATED_ENDPOINT": endpoint,
        "DPL_CURATED_ACCESS_KEY_ID": curated_key,
        "DPL_CURATED_SECRET_ACCESS_KEY": "b" * 64,
    }
    mirror = resolve_object_store(
        StorageRole.RAW_MIRROR_READ, environ=env, allow_legacy_credentials=False
    )
    archive = resolve_object_store(
        StorageRole.CURATED_PUBLISH, environ=env, allow_legacy_credentials=False
    )
    assert mirror.access_key_id.reveal() == mirror_key
    assert archive.access_key_id.reveal() == curated_key
    assert (mirror.location.bucket, archive.location.bucket) == (
        "registry-mirror",
        "curated-archive",
    )
    assert archive.location.key_prefix == "research/curated"
