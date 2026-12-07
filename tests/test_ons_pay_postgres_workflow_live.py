"""Opt-in synthetic source-to-PostgreSQL tests in a fixture-owned persistent service."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from test_ons_pay_curation import _ingested_fixture
from test_ons_pay_postgres_workflow import _snapshot, arguments
from test_ons_pay_refresh import _source
from test_postgres_dataset_service_live import _connect, _create_login
from test_postgres_dataset_service_live import service_target as service_target

from data_platform_pipelines.gdp_resilience.deploy import DatabaseTarget, DeploymentError
from data_platform_pipelines.ons_pay.catalog import VintageKey
from data_platform_pipelines.ons_pay.curation import curate_ons_pay
from data_platform_pipelines.ons_pay.postgres_cli import TABLES, main
from data_platform_pipelines.ons_pay.publish_cli import run_publication
from data_platform_pipelines.ons_pay.publish_evidence import PublicationArchive
from data_platform_pipelines.promotion.neon import _ons_plans, _publish_ons
from data_platform_pipelines.serving.postgres_service import apply_migrations

pytestmark = pytest.mark.skipif(
    os.environ.get("DPL_POSTGRES_SERVICE_LIVE") != "1" or os.name != "posix",
    reason="explicit opt-in, local Docker Compose and POSIX evidence storage required",
)


def _setup(target: Any) -> tuple[str, str]:
    password = secrets.token_hex(32)
    with _connect(target.dsn) as admin:
        admin.execute((target.repository / "sql/platform/001_pipeline_runs.sql").read_text())
        admin.commit()
        apply_migrations(admin)
        for login, role in (("writer", "dpl_curated_writer"), ("reader", "dpl_curated_reader")):
            _create_login(admin, login, role, password)
    return (
        make_conninfo(target.dsn, user="writer", password=password),
        make_conninfo(target.dsn, user="reader", password=password),
    )


def _verify(result: dict[str, Any], root: Path, table: str, dsn: str) -> tuple[int, dict[str, Any]]:
    return run_publication(
        [
            "--data-root",
            str(root),
            "--model-version",
            "1",
            "--registry-commit",
            result["vintage"]["registry_commit"],
            "--source-sha256",
            result["vintage"]["source_sha256"],
            "--table",
            table,
            "--sink",
            "postgresql",
            "--target-id",
            result["target_id"],
            "--verify",
            "--baseline-attempt-id",
            result["attempts"][table],
        ],
        environ={"ONS_PAY_POSTGRES_DSN": dsn},
    )


def test_apply_replay_restart_and_independent_reader(
    tmp_path: Path, service_target: Any, monkeypatch: Any, capsys: Any
) -> None:
    writer, reader = _setup(service_target)
    # Exercise the same explicit --env-file path used with Neon, without
    # exposing the generated fixture password through CLI output.
    monkeypatch.delenv("ONS_PAY_POSTGRES_DSN", raising=False)
    monkeypatch.delenv("DATABASE_URL_UNPOOLED", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    env_file = tmp_path / ".env.local"
    env_file.write_text(f"DATABASE_URL_UNPOOLED={writer}\n", encoding="utf-8")
    source = _source(tmp_path)
    argv = [*arguments(tmp_path, source), "--env-file", str(env_file)]
    root = tmp_path / "curated"
    main([*argv, "--apply"])
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "published"
    assert [item["status"] for item in result["publications"]] == ["accepted", "accepted"]
    archive = PublicationArchive(root)
    evidence_before = _snapshot(archive.root)
    assert len(archive.history()) == len(TABLES)
    with _connect(reader) as connection:
        references = connection.execute(
            "SELECT table_name, attempt_id::text, evidence_sha256, evidence_path "
            "FROM dpl_curated.publications ORDER BY table_name"
        ).fetchall()
    assert len(references) == len(TABLES)
    for table, attempt_id, digest, evidence_path in references:
        path = root / evidence_path
        assert path.is_file(), "Indexed publication evidence must exist on disk"
        payload = path.read_bytes()
        assert hashlib.sha256(payload).hexdigest() == digest
        assert json.loads(payload)["run_id"] == attempt_id == result["attempts"][table]
    main([*argv, "--apply"])
    replayed = json.loads(capsys.readouterr().out)
    assert replayed["status"] == "published"
    assert all(item["evidence"]["replayed"] for item in replayed["publications"])
    assert _snapshot(archive.root) == evidence_before
    with _connect(reader) as connection:
        assert connection.execute("SELECT count(*) FROM dpl_curated.publications").fetchone() == (
            2,
        )
        for (path,) in connection.execute("SELECT evidence_path FROM dpl_curated.publications"):
            assert (root / path).is_file()
    service_target.compose("restart", "postgres")
    service_target.compose("up", "-d", "--wait", "postgres")
    port = int(service_target.compose("port", "postgres", "5432").rsplit(":", 1)[1])
    reader = make_conninfo(reader, port=port)
    writer = make_conninfo(writer, port=port)
    monkeypatch.setenv("ONS_PAY_POSTGRES_DSN", writer)
    before = _snapshot(root)
    for table in TABLES:
        code, verified = _verify(result, root, table, reader)
        assert code == 0 and verified["status"] == "verified"
    assert _snapshot(root) == before
    with _connect(make_conninfo(service_target.dsn, port=port)) as admin:
        admin.execute(
            "UPDATE public.ons_pay_geography_year "
            "SET areas_total = areas_total + 1, areas_with_pay = areas_with_pay + 1"
        )
    assert _verify(result, root, TABLES[0], reader)[0] == 3
    assert _snapshot(root) == before
    # Historical evidence replay must not hide current sink drift.
    with pytest.raises(SystemExit):
        main([*argv, "--apply"])
    assert json.loads(capsys.readouterr().out)["status"] == "failed"
    assert _snapshot(archive.root) == evidence_before


def test_partial_table_failure_never_indexes_a_batch(
    tmp_path: Path, service_target: Any, monkeypatch: Any, capsys: Any
) -> None:
    writer, reader = _setup(service_target)
    monkeypatch.setenv("ONS_PAY_POSTGRES_DSN", writer)
    with _connect(service_target.dsn) as admin:
        admin.execute(
            "CREATE FUNCTION public.reject_test_row() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'test-secret-row-value'; END $$"
        )
        admin.execute(
            "CREATE TRIGGER reject_test BEFORE INSERT ON public.ons_pay_local_authority_yoy "
            "FOR EACH ROW EXECUTE FUNCTION public.reject_test_row()"
        )
    with pytest.raises(SystemExit):
        main([*arguments(tmp_path, _source(tmp_path)), "--apply"])
    output = capsys.readouterr().out
    assert "test-secret" not in output
    result = json.loads(output)
    assert result["status"] == "failed"
    assert [item["status"] for item in result["publications"]] == ["accepted", "failed"]
    history = PublicationArchive(tmp_path / "curated").history()
    assert sorted(item.to_dict()["outcome"] for item in history) == ["accepted", "failed"]
    with _connect(reader) as connection:
        assert connection.execute("SELECT count(*) FROM dpl_curated.publications").fetchone() == (
            0,
        )
        assert connection.execute(
            "SELECT count(*) FROM public.ons_pay_local_authority_yoy"
        ).fetchone() == (0,)


def test_conflicting_index_rolls_back_the_entire_registration(
    tmp_path: Path, service_target: Any, monkeypatch: Any, capsys: Any
) -> None:
    writer, reader = _setup(service_target)
    monkeypatch.setenv("ONS_PAY_POSTGRES_DSN", writer)
    argv = arguments(tmp_path, _source(tmp_path))
    main([*argv, "--apply"])
    capsys.readouterr()
    with _connect(service_target.dsn) as admin:
        admin.execute("DELETE FROM dpl_curated.publications WHERE table_name = 'geography_year'")
        admin.execute("UPDATE dpl_curated.publications SET evidence_path = 'conflicting-reference'")
    with pytest.raises(SystemExit):
        main([*argv, "--apply"])
    assert json.loads(capsys.readouterr().out)["status"] == "failed"
    with _connect(reader) as connection:
        assert connection.execute(
            "SELECT table_name, evidence_path FROM dpl_curated.publications"
        ).fetchall() == [("local_authority_yoy", "conflicting-reference")]


def test_production_promotion_logic_with_disposable_database(
    tmp_path: Path, service_target: Any
) -> None:
    """Exercise the real promotion logic only against the fixture-owned database."""
    address = conninfo_to_dict(service_target.dsn)
    if address["host"] not in {"127.0.0.1", "localhost"}:
        pytest.skip("This proof requires the loopback fixture target.")
    writer, reader = _setup(service_target)
    target = DatabaseTarget(
        "local-ci-promotion", address["host"], address["dbname"], int(address["port"])
    )
    settings = {
        "DPL_GDP_POSTGRES_WRITER_DSN": writer,
        "DPL_GDP_POSTGRES_READER_DSN": reader,
    }
    store, receipt = _ingested_fixture(tmp_path)
    root = tmp_path / "curated"
    curated = curate_ons_pay(input_receipt=receipt, store=store, output_root=root)
    pins = json.loads(curated.receipt_path.read_text())["input"]
    key = VintageKey(1, pins["registry_commit"], pins["source_sha256"])
    plans = _ons_plans(root, key)
    args = argparse.Namespace(
        data_root=root,
        registry_commit=key.registry_commit,
        source_sha256=key.source_sha256,
        attempt_id=str(uuid4()),
    )
    first = _publish_ons(args, target, settings, key, plans)
    assert first["status"] == "verified"
    assert _publish_ons(args, target, settings, key, plans) == first
    with _connect(service_target.dsn) as admin:
        admin.execute(
            "UPDATE public.ons_pay_geography_year "
            "SET areas_total = areas_total + 1, areas_with_pay = areas_with_pay + 1"
        )
    with pytest.raises(DeploymentError, match="refusing implicit repair"):
        _publish_ons(args, target, settings, key, plans)
