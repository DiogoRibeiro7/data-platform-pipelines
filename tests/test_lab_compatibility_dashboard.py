"""Byte-equality with data-platform-lab for the economic dashboard bundle and its script.

The archive keys ``economic-dashboard/v1/<pin>/...``, the objects stored under them, the
manifest that ``scripts/economic_dashboard_bundle.mjs`` writes (whose SHA-256 is the pin) and
every refusal must not change when the lab starts using these copies: published bundles are
read back by their pins. In the lab, the dashboard repository that a bundle must come from is a
constant; here it is a required parameter. Every expected value below was computed by running
the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export, with DataExcept 1.2.0,
DuckDB 2.0.1 and pyarrow 26.0.1, on Python 3.13 and Node.js 24) with that constant replaced by
the fictional ``REPOSITORY`` below, and frozen here; the same scenarios, run on the unchanged lab
code and on these copies given the lab's own repository name, produced identical results. The
scenario code is shared: it is the code that ran against the lab. The dashboard checkout is a
fictional stand-in with the two modules the script imports, built as a Git commit with a fixed
identity and time.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.economic_dashboard import bundle

SOURCE_COMMIT = "3c77d3129c0fd0676b63c0ffa518bc9b7d261211"
REPOSITORY = "example-owner/example-dashboard"
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "economic_dashboard_bundle.mjs"
NODE = shutil.which("node")


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# serving/economic_dashboard.py and scripts/economic_dashboard_bundle.mjs at SOURCE_COMMIT.
# ``scenarios`` takes ``modules``, which supplies, in the roles the lab's play: ``digest``,
# ``inventory(payload, pin)``, ``publish(store, root, pin)`` and ``retrieve(store, root, pin)``;
# ``command(checkout, commit, output, *rest)``, the Node.js command line that runs the bundle
# script; ``repository``, the dashboard repository the bundles name; ``node``, the Node.js
# executable; and ``LocalBlobStore``. ``scratch`` is an empty directory.

COMMIT_TIME = 1767225600
"""2026-01-01T00:00:00Z: the author and committer time of the fixture dashboard commit."""
SERIES = {
    "worldbank/PRT/gdp_growth": (
        "year,value\n2021,5.5\n2022,6.8\n2023,2.3\n",
        "2026-01-02T00:00:00Z",
    ),
    "eurostat/PRT/unemployment": ("year,value\n2022,6.1\n2023,6.5\n", "2026-01-03T00:00:00Z"),
    "undp/PRT/hdi": ("year,value\n2022,0.874\n", "2026-01-04T00:00:00Z"),
}
TARGETS_JS = """export const fullTargets = () => [
  { source: 'worldbank', country: 'PRT', id: 'gdp_growth' },
  { source: 'eurostat', country: 'PRT', id: 'unemployment' },
  { source: 'undp', country: 'PRT', id: 'hdi' },
];
export const targetKey = target => `${target.source}/${target.country}/${target.id}`;
"""
DOWNLOAD_JS = """import fs from 'node:fs/promises';
import path from 'node:path';

export async function readVerifiedVintage(directory, target) {
  const key = `${target.source}/${target.country}/${target.id}`;
  const csv = await fs.readFile(path.join(directory, key + '.csv'), 'utf8');
  const metadataText = await fs.readFile(path.join(directory, key + '.csv.meta.json'), 'utf8');
  const metadata = JSON.parse(metadataText);
  const rows = csv.trim().split('\\n').slice(1);
  const series = rows.map(line => ({ year: Number(line.split(',')[0]) }));
  return { csv, metadataText, metadata, series };
}
"""


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _git(root: Path, *args: str, stdin: bytes | None = None) -> str:
    command = ["git", "-C", str(root), *args]
    result = subprocess.run(command, input=stdin, capture_output=True, check=True)
    return result.stdout.decode("utf-8").strip()


def _checkout(root: Path, files: dict[str, bytes]) -> str:
    """A Git checkout of ``files`` whose HEAD is one commit with a fixed identity and time."""
    root.mkdir(parents=True)
    _git(root, "init", "-q")
    _git(root, "config", "core.autocrlf", "false")
    for name, payload in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    _git(root, "add", "--", *files)
    tree = _git(root, "write-tree")
    identity = f"Example <example@example.org> {COMMIT_TIME} +0000"
    body = f"tree {tree}\nauthor {identity}\ncommitter {identity}\n\nExample dashboard\n"
    commit = _git(root, "hash-object", "-t", "commit", "-w", "--stdin", stdin=body.encode())
    _git(root, "update-ref", "HEAD", commit)
    return commit


def _metadata(retrieved_at: str) -> bytes:
    return json.dumps({"retrievedAt": retrieved_at, "unit": "example"}, indent=2).encode()


def _dashboard(root: Path) -> str:
    files = {
        "package.json": b'{"type": "module"}\n',
        "scripts/snapshot-targets.js": TARGETS_JS.encode(),
        "scripts/download-data.js": DOWNLOAD_JS.encode(),
    }
    for key, (csv, retrieved_at) in SERIES.items():
        files[f"data/csv/{key}.csv"] = csv.encode()
        files[f"data/csv/{key}.csv.meta.json"] = _metadata(retrieved_at)
    return _checkout(root, files)


def _listing(directory: Path) -> list[list[Any]]:
    return sorted(
        [path.relative_to(directory).as_posix(), path.stat().st_size, _digest(path.read_bytes())]
        for path in directory.rglob("*")
        if path.is_file()
    )


def _node(modules: Any, scratch: Path, arguments: list[str]) -> dict[str, Any]:
    """Run the script; keep its exit status, its report, and the message of any error."""
    result = subprocess.run([modules.node, *arguments], capture_output=True, check=False)
    stderr = result.stderr.decode("utf-8", "replace")
    errors = [line for line in stderr.splitlines() if line.startswith("Error")]
    message = errors[0] if errors else ""
    for form in sorted({str(scratch), str(scratch.resolve())}, key=len, reverse=True):
        message = message.replace(form, "<scratch>")
    stdout = result.stdout.decode("utf-8")
    return {
        "status": result.returncode,
        "stdout": json.loads(stdout) if result.returncode == 0 else stdout,
        "error": message.replace("\\", "/"),
    }


def _rewrite_manifest(directory: Path, **changes: Any) -> str:
    """Change a bundle's manifest (and the listed files' entries); return its new pin."""
    manifest = json.loads((directory / "manifest.json").read_bytes())
    manifest.update(changes)
    for entry in manifest["files"]:
        payload = (directory / entry["path"]).read_bytes()
        entry.update(sha256=_digest(payload), size=len(payload))
    payload = (json.dumps(manifest, indent=2) + "\n").encode()
    (directory / "manifest.json").write_bytes(payload)
    return _digest(payload)


def script_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Bundles and refusals of the bundle script, from a fictional dashboard checkout."""
    checkout = scratch / "dashboard"
    commit = _dashboard(checkout)
    results: dict[str, Any] = {"commit": commit}

    def run(output: str, *rest: str, at: str = commit) -> dict[str, Any]:
        return _node(
            modules, scratch, modules.command(str(checkout), at, str(scratch / output), *rest)
        )

    results["baseline"] = run("baseline")
    results["baseline_files"] = _listing(scratch / "baseline")
    results["baseline_manifest"] = (scratch / "baseline" / "manifest.json").read_text("utf-8")
    pin = results["baseline"]["stdout"]["manifestSha256"]
    results["child"] = run("child", "baseline", str(scratch / "baseline"), pin)
    results["child_manifest"] = (scratch / "child" / "manifest.json").read_text("utf-8")
    results["checkout_after_child"] = _git(checkout, "status", "--porcelain")

    older = scratch / "older"
    shutil.copytree(scratch / "baseline", older)
    (older / "undp/PRT/hdi.csv.meta.json").write_bytes(_metadata("2025-12-31T00:00:00Z"))
    older_pin = _rewrite_manifest(older)
    other = scratch / "other"
    shutil.copytree(scratch / "baseline", other)
    other_pin = _rewrite_manifest(other, sourceRepository="example-owner/another-dashboard")
    shorter = scratch / "shorter"
    shutil.copytree(scratch / "baseline", shorter)
    shorter_pin = _rewrite_manifest(shorter, seriesCount=2)
    refusals = [
        run("r1", at="b" * 40),
        run("r2", at="main"),
        run("r3", "nightly"),
        run("r4", "baseline", str(scratch / "baseline")),
        run("r5", "baseline", str(scratch / "baseline"), "x" * 64),
        run("r6", "refresh"),
        run("r7", "baseline", str(scratch / "baseline"), "0" * 64),
        run("r8", "baseline", str(other), other_pin),
        run("r9", "baseline", str(shorter), shorter_pin),
        run("r10", "baseline", str(older), older_pin),
        run("baseline"),
    ]
    (checkout / "data/csv/undp/PRT/hdi.csv").write_bytes(b"year,value\n2022,0.875\n")
    refusals.append(run("r11"))
    results["refusals"] = refusals
    results["refused_outputs"] = sorted(
        name for name in (f"r{number}" for number in range(1, 12)) if (scratch / name).exists()
    )
    return results


def _bundle(root: Path, repository: str, series: dict[str, Any] = SERIES, **changes: Any) -> str:
    """Write a bundle of ``series`` under ``root``; return the pin of its manifest."""
    entries = []
    for key, (csv, retrieved_at) in series.items():
        for name, payload in (
            (f"{key}.csv", csv.encode()),
            (f"{key}.csv.meta.json", _metadata(retrieved_at)),
        ):
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
            entries.append({"path": name, "sha256": _digest(payload), "size": len(payload)})
    manifest = {
        "schemaVersion": 1,
        "sourceRepository": repository,
        "sourceCommit": "c" * 40,
        "seriesCount": len(series),
        "files": entries,
        **changes,
    }
    payload = (json.dumps(manifest, indent=2) + "\n").encode()
    (root / "manifest.json").write_bytes(payload)
    return _digest(payload)


def _outcome(function: Callable[[], Any]) -> str:
    try:
        function()
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return "ok"


def archive_scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Keys, objects, read-back and refusals of publish, retrieve and inventory."""
    repository = modules.repository
    pin = _bundle(scratch / "bundle", repository)
    store = modules.LocalBlobStore(scratch / "archive")
    results: dict[str, Any] = {"pin": pin, "prefix": modules.PREFIX}
    modules.publish(store, scratch / "bundle", pin)
    results["archive"] = _listing(store.root)
    modules.publish(store, scratch / "bundle", pin)
    results["archive_after_replay"] = _listing(store.root)
    modules.retrieve(store, scratch / "read-back", pin)
    results["read_back"] = _listing(scratch / "read-back")
    child_pin = _bundle(scratch / "child", repository, parentManifestSha256=pin)
    modules.publish(store, scratch / "child", child_pin)
    results["child_pin"] = child_pin
    results["archive_with_child"] = _listing(store.root)
    results["inventory"] = modules.inventory(
        (scratch / "child" / "manifest.json").read_bytes(), child_pin
    )

    def manifest(**changes: Any) -> tuple[bytes, str]:
        document = json.loads((scratch / "bundle" / "manifest.json").read_bytes())
        document.update(changes)
        payload = json.dumps(document).encode()
        return payload, _digest(payload)

    def first(**changes: Any) -> list[dict[str, Any]]:
        document = json.loads((scratch / "bundle" / "manifest.json").read_bytes())
        entries: list[dict[str, Any]] = document["files"]
        entries[0].update(changes)
        return entries

    files = json.loads((scratch / "bundle" / "manifest.json").read_bytes())["files"]
    cases = [
        manifest(),
        manifest(schemaVersion=2),
        manifest(sourceRepository="example-owner/another-dashboard"),
        manifest(sourceCommit="C" * 40),
        manifest(parentManifestSha256="P" * 64),
        manifest(parentManifestSha256=7),
        manifest(files=first(path="worldbank/prt/gdp_growth.csv")),
        manifest(files=first(path="imf/PRT/gdp_growth.csv")),
        manifest(files=first(sha256="0" * 63)),
        manifest(files=first(size=0)),
        manifest(files=first(size=1_000_001)),
        manifest(files=first(size=True)),
        manifest(files=[*files, files[0]]),
        manifest(files=files[:-1]),
        manifest(seriesCount=2),
        manifest(files=[]),
    ]
    results["inventory_refusals"] = [
        _outcome(partial(modules.inventory, payload, pin)) for payload, pin in cases
    ] + [_outcome(partial(modules.inventory, cases[0][0], "0" * 64))]

    other_pin = _bundle(scratch / "other", "example-owner/another-dashboard")
    damaged = scratch / "damaged"
    shutil.copytree(scratch / "bundle", damaged)
    (damaged / "undp/PRT/hdi.csv").write_bytes(b"year,value\n2022,0.875\n")
    orphan_pin = _bundle(scratch / "orphan", repository, parentManifestSha256="d" * 64)
    smaller = scratch / "smaller"
    two = {key: value for key, value in SERIES.items() if not key.startswith("undp")}
    smaller_pin = _bundle(smaller, repository, two, parentManifestSha256=pin)
    conflict = modules.LocalBlobStore(scratch / "conflict")
    conflict.put_bytes(f"{modules.PREFIX}/{pin}/undp/PRT/hdi.csv", b"year,value\n")
    (scratch / "exists").mkdir()
    store.put_bytes(f"{modules.PREFIX}/{pin}/eurostat/PRT/unemployment.csv", b"damaged")
    results["archive_refusals"] = [
        _outcome(lambda: modules.publish(store, scratch / "bundle", "0" * 64)),
        _outcome(lambda: modules.publish(store, scratch / "other", other_pin)),
        _outcome(lambda: modules.publish(store, damaged, pin)),
        _outcome(lambda: modules.publish(store, scratch / "orphan", orphan_pin)).split(":")[0],
        _outcome(lambda: modules.publish(store, smaller, smaller_pin)),
        _outcome(lambda: modules.publish(conflict, scratch / "bundle", pin)),
        _outcome(lambda: modules.publish(store, scratch / "child", child_pin)),
        _outcome(lambda: modules.retrieve(store, scratch / "invalid", "Z" * 64)),
        _outcome(lambda: modules.retrieve(store, scratch / "corrupt", pin)),
        _outcome(lambda: modules.retrieve(store, scratch / "exists", child_pin)).split(":")[0],
        _outcome(lambda: modules.retrieve(store, scratch / "missing" / "nested", child_pin)).split(
            ":"
        )[0],
    ]
    results["refused_reads"] = sorted(
        name for name in ("invalid", "corrupt", "missing") if (scratch / name).exists()
    )
    results["conflict_archive"] = _listing(conflict.root)
    return results


def end_to_end_scenario(modules: Any, scratch: Path) -> dict[str, Any]:
    """A bundle from the script, published, read back and published again as a child."""
    checkout = scratch / "dashboard"
    commit = _dashboard(checkout)
    first = _node(modules, scratch, modules.command(str(checkout), commit, str(scratch / "first")))
    pin = first["stdout"]["manifestSha256"]
    store = modules.LocalBlobStore(scratch / "archive")
    modules.publish(store, scratch / "first", pin)
    modules.retrieve(store, scratch / "parent", pin)
    second = _node(
        modules,
        scratch,
        modules.command(
            str(checkout), commit, str(scratch / "second"), "baseline", str(scratch / "parent"), pin
        ),
    )
    modules.publish(store, scratch / "second", second["stdout"]["manifestSha256"])
    return {"first": first, "second": second, "archive": _listing(store.root)}


def scenarios(modules: Any, scratch: Path) -> dict[str, Any]:
    """Run every scenario, each in its own empty directory under ``scratch``."""
    results: dict[str, Any] = {}
    for name, scenario in (
        ("archive", archive_scenarios),
        ("script", script_scenarios),
        ("end_to_end", end_to_end_scenario),
    ):
        directory = scratch / name
        directory.mkdir()
        results[name] = scenario(modules, directory)
    return results


# Frozen values, computed by the scenario code above from the lab at SOURCE_COMMIT.

FROZEN: dict[str, Any] = {
    "archive": {
        "archive": [
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/manifest.json"
                ),
                1149,
                "9dab5c4033f74688bfbbbbfef7799bc2301c400ae2dd400aba4bca96f930ff5c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv"
                ),
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv.meta.json"
                ),
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "archive_after_replay": [
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/manifest.json"
                ),
                1149,
                "9dab5c4033f74688bfbbbbfef7799bc2301c400ae2dd400aba4bca96f930ff5c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv"
                ),
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv.meta.json"
                ),
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "archive_refusals": [
            "ValueError: Manifest hash mismatch",
            "ValueError: Invalid bundle source",
            "ValueError: Object integrity mismatch",
            "FileNotFoundError",
            "ValueError: Parent inventory differs",
            "ValueError: Archive object conflict",
            "ValueError: Object integrity mismatch",
            "ValueError: Invalid manifest pin",
            "ValueError: Object integrity mismatch",
            "FileExistsError",
            "FileNotFoundError",
        ],
        "archive_with_child": [
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/manifest.json"
                ),
                1149,
                "9dab5c4033f74688bfbbbbfef7799bc2301c400ae2dd400aba4bca96f930ff5c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv"
                ),
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv.meta.json"
                ),
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/manifest.json"
                ),
                1243,
                "b64fb253ef79d48750210195af97a37e3c6e6424ffe59758aab33c68baea1107",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/undp/PRT/hdi.csv"
                ),
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/undp/PRT/hdi.csv.meta.json"
                ),
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/b64fb253ef79d48750210195af97a37e3c6e6424ff"
                    "e59758aab33c68baea1107/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "child_pin": "b64fb253ef79d48750210195af97a37e3c6e6424ffe59758aab33c68baea1107",
        "conflict_archive": [
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/undp/PRT/hdi.csv"
                ),
                11,
                "5152a65f047bb2dba6b6e06f3ff057eab4dae7cc0434114457ff605a70313ed6",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/9dab5c4033f74688bfbbbbfef7799bc2301c400ae2"
                    "dd400aba4bca96f930ff5c/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "inventory": {
            "eurostat/PRT/unemployment.csv": [
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
                29,
            ],
            "eurostat/PRT/unemployment.csv.meta.json": [
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
                64,
            ],
            "undp/PRT/hdi.csv": [
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
                22,
            ],
            "undp/PRT/hdi.csv.meta.json": [
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
                64,
            ],
            "worldbank/PRT/gdp_growth.csv": [
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
                38,
            ],
            "worldbank/PRT/gdp_growth.csv.meta.json": [
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
                64,
            ],
        },
        "inventory_refusals": [
            "ok",
            "ValueError: Invalid bundle source",
            "ValueError: Invalid bundle source",
            "ValueError: Invalid bundle source",
            "ValueError: Invalid parent manifest identity",
            "ValueError: Invalid parent manifest identity",
            "ValueError: Invalid bundle object",
            "ValueError: Invalid bundle object",
            "ValueError: Invalid bundle object",
            "ValueError: Invalid bundle object",
            "ValueError: Invalid bundle object",
            "ValueError: Invalid bundle object",
            "ValueError: Invalid bundle object",
            "ValueError: Incomplete bundle",
            "ValueError: Incomplete bundle",
            "ValueError: Incomplete bundle",
            "ValueError: Manifest hash mismatch",
        ],
        "pin": "9dab5c4033f74688bfbbbbfef7799bc2301c400ae2dd400aba4bca96f930ff5c",
        "prefix": "economic-dashboard/v1",
        "read_back": [
            [
                "eurostat/PRT/unemployment.csv",
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                "eurostat/PRT/unemployment.csv.meta.json",
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                "manifest.json",
                1149,
                "9dab5c4033f74688bfbbbbfef7799bc2301c400ae2dd400aba4bca96f930ff5c",
            ],
            [
                "undp/PRT/hdi.csv",
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                "undp/PRT/hdi.csv.meta.json",
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                "worldbank/PRT/gdp_growth.csv",
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                "worldbank/PRT/gdp_growth.csv.meta.json",
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "refused_reads": [],
    },
    "end_to_end": {
        "archive": [
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/manifest.json"
                ),
                1149,
                "9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c",
            ],
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/undp/PRT/hdi.csv"
                ),
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/undp/PRT/hdi.csv.meta.json"
                ),
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea"
                    "38013fa36239c391a75a9c/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/eurostat/PRT/unemployment.csv"
                ),
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/eurostat/PRT/unemployment.csv.meta.json"
                ),
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/manifest.json"
                ),
                1243,
                "ec90ad7b03db52bcc808e00fec7f447f1fb013e00c66b62aaa44fed0a476b84b",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/undp/PRT/hdi.csv"
                ),
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/undp/PRT/hdi.csv.meta.json"
                ),
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/worldbank/PRT/gdp_growth.csv"
                ),
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                (
                    "economic-dashboard/v1/ec90ad7b03db52bcc808e00fec7f447f1fb013e00c"
                    "66b62aaa44fed0a476b84b/worldbank/PRT/gdp_growth.csv.meta.json"
                ),
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "first": {
            "error": "",
            "status": 0,
            "stdout": {
                "manifestSha256": (
                    "9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c"
                ),
                "parentManifestSha256": None,
                "seriesCount": 3,
            },
        },
        "second": {
            "error": "",
            "status": 0,
            "stdout": {
                "manifestSha256": (
                    "ec90ad7b03db52bcc808e00fec7f447f1fb013e00c66b62aaa44fed0a476b84b"
                ),
                "parentManifestSha256": (
                    "9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c"
                ),
                "seriesCount": 3,
            },
        },
    },
    "script": {
        "baseline": {
            "error": "",
            "status": 0,
            "stdout": {
                "manifestSha256": (
                    "9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c"
                ),
                "parentManifestSha256": None,
                "seriesCount": 3,
            },
        },
        "baseline_files": [
            [
                "eurostat/PRT/unemployment.csv",
                29,
                "987f67a733ad6976b803296854d83b37e0cacaf21f83dea4725bf2199ba097e5",
            ],
            [
                "eurostat/PRT/unemployment.csv.meta.json",
                64,
                "19edc855c29bc5e7b1e826df84879468db0868f463b023f512ea26986238df76",
            ],
            [
                "manifest.json",
                1149,
                "9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c",
            ],
            [
                "undp/PRT/hdi.csv",
                22,
                "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603bbc152792ecc2f5f5c",
            ],
            [
                "undp/PRT/hdi.csv.meta.json",
                64,
                "54951615541d9a62aaed9821b984dedb9da657469a2e3af9a0fb5bf0c027525c",
            ],
            [
                "worldbank/PRT/gdp_growth.csv",
                38,
                "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373d5336456d126bbeb9",
            ],
            [
                "worldbank/PRT/gdp_growth.csv.meta.json",
                64,
                "d080cf1fb681992943694380a335be18e283099f9e0e19f5891f5698679c38f6",
            ],
        ],
        "baseline_manifest": (
            "{\n"
            '  "schemaVersion": 1,\n'
            '  "sourceRepository": "example-owner/example-dashboard",\n'
            '  "sourceCommit": "9ac9f550e7ae645b0a14e082682b0172985fb052",\n'
            '  "seriesCount": 3,\n'
            '  "files": [\n'
            "    {\n"
            '      "path": "worldbank/PRT/gdp_growth.csv",\n'
            '      "sha256": "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373'
            'd5336456d126bbeb9",\n'
            '      "size": 38\n'
            "    },\n"
            "    {\n"
            '      "path": "worldbank/PRT/gdp_growth.csv.meta.json",\n'
            '      "sha256": "d080cf1fb681992943694380a335be18e283099f9e0e19f'
            '5891f5698679c38f6",\n'
            '      "size": 64\n'
            "    },\n"
            "    {\n"
            '      "path": "eurostat/PRT/unemployment.csv",\n'
            '      "sha256": "987f67a733ad6976b803296854d83b37e0cacaf21f83dea'
            '4725bf2199ba097e5",\n'
            '      "size": 29\n'
            "    },\n"
            "    {\n"
            '      "path": "eurostat/PRT/unemployment.csv.meta.json",\n'
            '      "sha256": "19edc855c29bc5e7b1e826df84879468db0868f463b023f'
            '512ea26986238df76",\n'
            '      "size": 64\n'
            "    },\n"
            "    {\n"
            '      "path": "undp/PRT/hdi.csv",\n'
            '      "sha256": "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603b'
            'bc152792ecc2f5f5c",\n'
            '      "size": 22\n'
            "    },\n"
            "    {\n"
            '      "path": "undp/PRT/hdi.csv.meta.json",\n'
            '      "sha256": "54951615541d9a62aaed9821b984dedb9da657469a2e3af'
            '9a0fb5bf0c027525c",\n'
            '      "size": 64\n'
            "    }\n"
            "  ]\n"
            "}\n"
        ),
        "checkout_after_child": "",
        "child": {
            "error": "",
            "status": 0,
            "stdout": {
                "manifestSha256": (
                    "ec90ad7b03db52bcc808e00fec7f447f1fb013e00c66b62aaa44fed0a476b84b"
                ),
                "parentManifestSha256": (
                    "9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c"
                ),
                "seriesCount": 3,
            },
        },
        "child_manifest": (
            "{\n"
            '  "schemaVersion": 1,\n'
            '  "sourceRepository": "example-owner/example-dashboard",\n'
            '  "sourceCommit": "9ac9f550e7ae645b0a14e082682b0172985fb052",\n'
            '  "parentManifestSha256": '
            '"9cd2188e0fc6f014d8fde728a3aa1cecdd16a6b9ea38013fa36239c391a75a9c",\n'
            '  "seriesCount": 3,\n'
            '  "files": [\n'
            "    {\n"
            '      "path": "worldbank/PRT/gdp_growth.csv",\n'
            '      "sha256": "cf09dd24251664ba14095ef0b4f06273ed7107a68f84373'
            'd5336456d126bbeb9",\n'
            '      "size": 38\n'
            "    },\n"
            "    {\n"
            '      "path": "worldbank/PRT/gdp_growth.csv.meta.json",\n'
            '      "sha256": "d080cf1fb681992943694380a335be18e283099f9e0e19f'
            '5891f5698679c38f6",\n'
            '      "size": 64\n'
            "    },\n"
            "    {\n"
            '      "path": "eurostat/PRT/unemployment.csv",\n'
            '      "sha256": "987f67a733ad6976b803296854d83b37e0cacaf21f83dea'
            '4725bf2199ba097e5",\n'
            '      "size": 29\n'
            "    },\n"
            "    {\n"
            '      "path": "eurostat/PRT/unemployment.csv.meta.json",\n'
            '      "sha256": "19edc855c29bc5e7b1e826df84879468db0868f463b023f'
            '512ea26986238df76",\n'
            '      "size": 64\n'
            "    },\n"
            "    {\n"
            '      "path": "undp/PRT/hdi.csv",\n'
            '      "sha256": "982c5dd5d2001815f01ad2ae38bfedaa54f6c2e8374603b'
            'bc152792ecc2f5f5c",\n'
            '      "size": 22\n'
            "    },\n"
            "    {\n"
            '      "path": "undp/PRT/hdi.csv.meta.json",\n'
            '      "sha256": "54951615541d9a62aaed9821b984dedb9da657469a2e3af'
            '9a0fb5bf0c027525c",\n'
            '      "size": 64\n'
            "    }\n"
            "  ]\n"
            "}\n"
        ),
        "commit": "9ac9f550e7ae645b0a14e082682b0172985fb052",
        "refusals": [
            {
                "error": "Error: Unexpected dashboard checkout",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Expected checkout, commit, output",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Invalid bundle mode",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Invalid parent selection",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Invalid parent selection",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Refresh requires an approved parent vintage",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Parent manifest mismatch",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Invalid parent inventory",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Invalid parent inventory",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Parent would revert reviewed baseline: undp/PRT/hdi",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: EEXIST: file already exists, mkdir '<scratch>/baseline'",
                "status": 1,
                "stdout": "",
            },
            {
                "error": "Error: Dashboard checkout must contain only reviewed tracked bytes",
                "status": 1,
                "stdout": "",
            },
        ],
        "refused_outputs": [],
    },
}


# The pipelines' modules in the lab's roles: the bundle module, bound to the fictional
# repository, and the bundle script, given it as its second argument.


def _command(checkout: str, commit: str, output: str, *rest: str) -> list[str]:
    return [str(SCRIPT), checkout, REPOSITORY, commit, output, *rest]


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    if NODE is None:
        pytest.skip("Node.js is not installed")
    modules = SimpleNamespace(
        digest=bundle.digest,
        inventory=partial(bundle.inventory, source_repository=REPOSITORY),
        publish=partial(bundle.publish, source_repository=REPOSITORY),
        retrieve=partial(bundle.retrieve, source_repository=REPOSITORY),
        PREFIX=bundle.PREFIX,
        command=_command,
        repository=REPOSITORY,
        node=NODE,
        LocalBlobStore=LocalBlobStore,
    )
    return scenarios(modules, tmp_path_factory.mktemp("compatibility"))


@pytest.mark.parametrize("name", sorted(FROZEN))
def test_the_pipelines_produce_what_the_lab_produced(results: dict[str, Any], name: str) -> None:
    """Each group of results, as JSON holds it, equals the lab's frozen above."""
    assert json.loads(json.dumps(results[name])) == FROZEN[name]


# The parameter that replaces the lab's constant. The lab has no counterpart to these: it names
# its repository in the code.


@pytest.mark.parametrize(
    "repository",
    ["", "example-owner", "example-owner/example-dashboard/extra", "example owner/dashboard"],
)
def test_the_bundle_refuses_a_malformed_source_repository(repository: str) -> None:
    payload = b"{}"
    with pytest.raises(ValueError, match="Invalid source repository"):
        bundle.inventory(payload, bundle.digest(payload), source_repository=repository)


@pytest.mark.parametrize("repository", ["", "example-owner"])
def test_the_script_refuses_a_missing_or_malformed_repository(
    tmp_path: Path, repository: str
) -> None:
    if NODE is None:
        pytest.skip("Node.js is not installed")
    command = [NODE, str(SCRIPT), str(tmp_path), repository, "a" * 40, str(tmp_path / "out")]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    assert result.returncode == 1
    assert "Error: Expected the dashboard repository as owner/name" in result.stderr
    assert not (tmp_path / "out").exists()


def test_the_command_line_requires_the_source_repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "bundle"
    pin = _bundle(root, REPOSITORY)
    archive = tmp_path / "archive"
    common = ["--bundle", str(root), "--pin", pin, "--local-archive", str(archive)]
    monkeypatch.setattr("sys.argv", ["bundle", "publish", *common])
    with pytest.raises(SystemExit) as refused:
        bundle.main()
    assert refused.value.code == 2
    assert "--source-repository" in capsys.readouterr().err
    assert not any(archive.rglob("*"))
    monkeypatch.setattr(
        "sys.argv", ["bundle", "publish", *common, "--source-repository", REPOSITORY]
    )
    bundle.main()
    assert json.loads(capsys.readouterr().out) == {"operation": "publish", "manifestSha256": pin}
    assert LocalBlobStore(archive).exists(f"{bundle.PREFIX}/{pin}/manifest.json")
