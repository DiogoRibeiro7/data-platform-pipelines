"""Opt-in transaction and reconciliation proof using only a disposable local database."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from data_platform_pipelines.gdp_resilience.postgres import (
    SCHEMA,
    TABLES,
    PublicationError,
    initialize_schema,
    load_gold,
    prepare_publication,
    publish,
)
from data_platform_pipelines.gdp_resilience.reader import GDPReader

pytestmark = pytest.mark.skipif(
    os.environ.get("DPL_GDP_POSTGRES_LIVE") != "1",
    reason="Requires a fresh disposable loopback PostgreSQL test database.",
)


def _independent_clients(app: Any, vintage: str, target: str) -> dict[str, bool]:
    """Exercise Python -I and optionally Rscript as separate credential-free processes."""
    import uvicorn

    scripts = Path(__file__).resolve().parents[1] / "examples"
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DPL_", "ONS_", "DATABASE_", "AWS_", "PG", "NEON_", "PYTHON"))
    }
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started and time.monotonic() < deadline:
                time.sleep(0.05)
            assert server.started
            result = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    str(scripts / "gdp_reader.py"),
                    "--base-url",
                    url,
                    "--target-id",
                    target,
                    "--vintage-sha256",
                    vintage,
                    "--table",
                    "country_economy_year",
                    "--limit",
                    "2",
                    "--offset",
                    "1",
                ],
                capture_output=True,
                text=True,
                timeout=90,
                env=environment,
                check=True,
            )
            python_page = json.loads(result.stdout)
            assert python_page["total"] == 1023 and len(python_page["rows"]) == 2
            assert python_page["vintage"]["vintage_sha256"] == vintage
            tested_r = os.environ.get("DPL_GDP_TEST_R") == "1"
            if tested_r:
                result = subprocess.run(
                    [
                        "Rscript",
                        "--vanilla",
                        str(scripts / "gdp_reader.R"),
                        url,
                        target,
                        vintage,
                        "country_economy_year",
                        "2",
                        "1",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=90,
                    env=environment,
                    check=True,
                )
                r_page = json.loads(result.stdout)
                assert len(r_page["rows"]) == len(python_page["rows"])
                for observed, expected in zip(r_page["rows"], python_page["rows"], strict=True):
                    assert set(observed) == set(expected)
                    for key, value in expected.items():
                        if type(value) is float:
                            assert observed[key] == pytest.approx(value, rel=1e-14, abs=0.0)
                        else:
                            assert observed[key] == value
                assert r_page["vintage"] == python_page["vintage"]["identity"]
            return {"python_client": True, "r_client": tested_r}
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            assert not thread.is_alive()


def test_four_table_publication_is_atomic_and_refuses_drift() -> None:
    import psycopg
    from fastapi.testclient import TestClient
    from psycopg.conninfo import conninfo_to_dict

    from data_platform_pipelines.gdp_resilience.reader_api import create_app

    evidence = Path(os.environ["DPL_GDP_TEST_EVIDENCE"])
    gold_root = Path(os.environ["DPL_GDP_TEST_GOLD_ROOT"])
    silver_root = Path(os.environ["DPL_GDP_TEST_SILVER_ROOT"])
    sources = Path(__file__).resolve().parents[1] / "configs/gdp-resilience-sources.json"
    silver = json.loads((evidence / "silver-replay.json").read_text())
    gold = json.loads((evidence / "gold-replay.json").read_text())
    plan = prepare_publication(
        sources,
        evidence / "handoffs",
        evidence / "silver-receipts" / Path(silver["receipt_path"]).name,
        silver_root,
        evidence / "gold-receipts" / Path(gold["receipt_path"]).name,
        gold_root,
        gold["vintage_sha256"],
    )
    tables = load_gold(plan)
    assert sum(len(item.rows) for item in tables) == 34_865
    dsns = [os.environ[f"DPL_GDP_TEST_{role}_DSN"] for role in ("ADMIN", "WRITER", "READER")]
    for dsn in dsns:
        info = conninfo_to_dict(dsn)
        # Never run intentionally destructive fault tests on hosted or existing databases.
        assert info.get("host") in {"localhost", "127.0.0.1"}
        assert info.get("dbname") == "dpl_gdp_ci"
    target = "local-ci-gdp"
    with (
        psycopg.connect(dsns[0], connect_timeout=10) as admin,
        psycopg.connect(dsns[1], connect_timeout=10) as writer,
        psycopg.connect(dsns[2], connect_timeout=10) as reader,
    ):
        assert admin.execute("SELECT to_regnamespace(%s)", (SCHEMA,)).fetchone() == (None,)
        admin.rollback()
        assert initialize_schema(admin)["created"] is True
        assert initialize_schema(admin)["created"] is False
        app = create_app(GDPReader(plan, tables, dsn=dsns[2], target_id=target))
        client = TestClient(app)
        prefix = "/v1/gdp-resilience"
        url = f"{prefix}/tables/country_economy_year"
        pins = {"vintage_sha256": plan.vintage}
        assert client.get(f"{prefix}/vintages").json() == {"vintages": []}
        assert client.get(url, params=pins).status_code == 404
        with pytest.raises(PublicationError, match="not accepted"):
            publish(reader, plan, tables, target_id=target, verify_only=True)

        # Fail during the last COPY, after the ledger and first three tables were inserted.
        admin.execute(
            f"ALTER TABLE {SCHEMA}.eurostat_concentration_year "
            "ADD CONSTRAINT ci_force_rollback CHECK (year < 0)"
        )
        admin.commit()
        with pytest.raises(psycopg.errors.CheckViolation):
            publish(writer, plan, tables, target_id=target, verify_only=False)
        for name in ("vintages", *TABLES):
            assert admin.execute(f"SELECT count(*) FROM {SCHEMA}.{name}").fetchone() == (0,)
        admin.execute(
            f"ALTER TABLE {SCHEMA}.eurostat_concentration_year DROP CONSTRAINT ci_force_rollback"
        )
        admin.commit()

        first = publish(writer, plan, tables, target_id=target, verify_only=False)
        assert first["created"] is True and first["status"] == "accepted"
        replay = publish(writer, plan, tables, target_id=target, verify_only=False)
        assert replay["created"] is False and replay["tables"] == first["tables"]
        checked = publish(reader, plan, tables, target_id=target, verify_only=True)
        assert checked["status"] == "verified" and checked["tables"] == first["tables"]
        assert admin.execute(f"SELECT count(*) FROM {SCHEMA}.vintages").fetchone() == (1,)
        admin.rollback()

        # Reconcile the complete accepted vintage through the actual API.
        discovery = client.get(f"{prefix}/vintages")
        assert discovery.status_code == 200, discovery.text
        (accepted,) = discovery.json()["vintages"]
        assert accepted["tables"] == first["tables"]
        for item in tables:
            spec = item.artifact.spec
            response = client.get(
                f"{prefix}/tables/{spec.name}", params={**pins, "limit": 2, "offset": 1}
            )
            assert response.status_code == 200, response.text
            page = response.json()
            assert page["total"] == spec.count
            assert page["rows"] == [
                dict(zip(spec.column_names, row, strict=True)) for row in item.rows[1:3]
            ]
            assert page["vintage"] == accepted
        response = client.get(url, params={**pins, "country_iso3": "PRT"})
        assert response.status_code == 200 and response.json()["total"] == 31
        assert client.get(url, params={**pins, "geo": "PT"}).status_code == 422
        assert client.get(url, params={"vintage_sha256": "f" * 64}).status_code == 404
        assert client.post(f"{prefix}/vintages").status_code == 405
        for dsn in dsns[:2]:
            unsafe = TestClient(create_app(GDPReader(plan, tables, dsn=dsn, target_id=target)))
            assert unsafe.get(f"{prefix}/vintages").status_code == 503
        admin.execute(
            f"GRANT UPDATE (population) ON {SCHEMA}.country_economy_year TO gdp_ci_reader"
        )
        admin.commit()
        assert client.get(url, params=pins).status_code == 503
        admin.execute(
            f"REVOKE UPDATE (population) ON {SCHEMA}.country_economy_year FROM gdp_ci_reader"
        )
        admin.commit()
        clients = _independent_clients(app, plan.vintage, target)

        # Both operational logins lack update privileges; verify never repairs drift.
        for connection in (writer, reader):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(f"UPDATE {SCHEMA}.country_economy_year SET population=0")
            connection.rollback()
        original = admin.execute(
            f"SELECT nominal_gdp_usd FROM {SCHEMA}.country_economy_year "
            "WHERE country_iso3='USA' AND year=2025 AND vintage_sha256=%s",
            (plan.vintage,),
        ).fetchone()
        assert original is not None
        admin.execute(
            f"UPDATE {SCHEMA}.country_economy_year SET nominal_gdp_usd=1 "
            "WHERE country_iso3='USA' AND year=2025 AND vintage_sha256=%s",
            (plan.vintage,),
        )
        admin.commit()
        # USA was altered, but even a Portugal-only page must fail closed.
        response = client.get(url, params={**pins, "country_iso3": "PRT"})
        assert response.status_code == 503 and dsns[2] not in response.text
        assert client.get(f"{prefix}/vintages").status_code == 503
        for connection, verify_only in ((reader, True), (writer, False)):
            with pytest.raises(PublicationError, match="read-back differs"):
                publish(connection, plan, tables, target_id=target, verify_only=verify_only)
        admin.execute(
            f"UPDATE {SCHEMA}.country_economy_year SET nominal_gdp_usd=%s "
            "WHERE country_iso3='USA' AND year=2025 AND vintage_sha256=%s",
            (original[0], plan.vintage),
        )
        admin.commit()
        assert (
            publish(reader, plan, tables, target_id=target, verify_only=True)["status"]
            == "verified"
        )
        assert client.get(url, params=pins).status_code == 200
    output = evidence / "postgres-validation.json"
    output.write_text(
        json.dumps(
            {
                "vintage_sha256": plan.vintage,
                "target_id": target,
                "rollback_proven": True,
                "read_only_verified": True,
                "immutable_replay": True,
                "altered_row_rejected": True,
                "research_api_verified": True,
                "drift_outside_page_rejected": True,
                **clients,
                "tables": first["tables"],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
