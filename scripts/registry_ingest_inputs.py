#!/usr/bin/env python3
"""Prepare the trusted inputs of a registry ingestion job from a clean registry checkout.

The generic curation and archive commands need an expected mirror inventory, the registry
catalogue and a verified raw cache, all from one pinned registry commit (see
docs/raw-mirror-inventory.md). In a workflow the registry is checked out at that commit, so
this script:

1. checks the checkout is at the job's commit and has no local changes;
2. builds the expected inventory with the registry's own ``scripts/mirror_to_r2.py``, which
   hashes every file against its metadata, and stamps it with the commit's date so the same
   commit always yields the same inventory bytes;
3. copies the recipe's source files into the content-addressed raw cache after checking their
   SHA-256, so curation runs offline and never needs the mirror's credentials.

It prints a JSON summary with the paths the next steps take.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import importlib.util
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

_COMMIT = re.compile(r"[0-9a-f]{40}")


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(root), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def read_job(path: Path) -> dict[str, str]:
    job = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(job, dict)
        or set(job) != {"schema_version", "registry_commit", "recipe"}
        or type(job["schema_version"]) is not int
        or job["schema_version"] != 1
        or not isinstance(job["registry_commit"], str)
        or _COMMIT.fullmatch(job["registry_commit"]) is None
        or not isinstance(job["recipe"], str)
    ):
        raise SystemExit(
            f"{path}: expected schema_version 1, a full registry_commit and a recipe path"
        )
    return job


def check_catalog(catalog_path: Path, items: list[dict[str, object]], commit: str) -> None:
    """Refuse a registry commit whose generated catalogue does not list its dataset folders.

    The registry regenerates datasets/catalog.json on main after each merge, so a commit on a pull
    request branch, or a merge commit before that regeneration, has folders the catalogue omits.
    """
    catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
    entries = catalog.get("datasets") if isinstance(catalog, dict) else None
    if not isinstance(entries, list):
        raise SystemExit(f"datasets/catalog.json at {commit} has no dataset list")
    listed = {entry.get("id") for entry in entries if isinstance(entry, dict)}
    present = {item["dataset_id"] for item in items}
    if listed != present:
        unlisted = ", ".join(sorted(str(name) for name in present - listed)) or "none"
        empty = ", ".join(sorted(str(name) for name in listed - present)) or "none"
        raise SystemExit(
            f"datasets/catalog.json at {commit} does not match the dataset folders "
            f"(not listed: {unlisted}; listed without files: {empty}). Pin a registry main "
            "commit from after Actions committed 'Regenerate registry catalogues and reports'."
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--job", type=Path, required=True)
    parser.add_argument("--registry-root", type=Path, required=True)
    parser.add_argument("--platform-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument(
        "--work", type=Path, required=True, help="Private directory for the inventory"
    )
    parser.add_argument("--cache-root", type=Path, required=True)
    args = parser.parse_args(argv)

    job = read_job(args.job)
    registry = args.registry_root.resolve()
    commit = job["registry_commit"]
    if _git(registry, "rev-parse", "HEAD") != commit:
        raise SystemExit(f"Registry checkout is not at {commit}")
    if _git(registry, "status", "--porcelain", "--", "datasets", "scripts/mirror_to_r2.py"):
        raise SystemExit("Registry checkout has local changes")

    spec = importlib.util.spec_from_file_location(
        "registry_mirror", registry / "scripts" / "mirror_to_r2.py"
    )
    if spec is None or spec.loader is None:
        raise SystemExit("Cannot load the registry's mirror script")
    mirror = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mirror
    spec.loader.exec_module(mirror)
    items = mirror.inventory(registry)
    check_catalog(registry / "datasets" / "catalog.json", items, commit)
    document = mirror.manifest(items, commit)
    committed = dt.datetime.fromisoformat(_git(registry, "show", "-s", "--format=%cI", commit))
    document["generated_at"] = committed.astimezone(dt.UTC).replace(microsecond=0).isoformat()

    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    inventory_path = work / "expected-mirror.json"
    inventory_path.write_text(json.dumps(document, sort_keys=True), encoding="utf-8")

    recipe_path = (args.platform_root / job["recipe"]).resolve()
    recipe = json.loads(recipe_path.read_text(encoding="utf-8"))
    by_path = {item["path"]: item for item in items}
    cache = args.cache_root.resolve()
    seeded = 0
    for table in recipe["tables"]:
        for source in table["sources"]:
            item = by_path.get(source)
            if item is None:
                raise SystemExit(f"{source} is not a canonical file at {commit}")
            body = (registry / source).read_bytes()
            if hashlib.sha256(body).hexdigest() != item["sha256"]:
                raise SystemExit(f"{source} does not match its registry SHA-256")
            target = cache / "sha256" / item["sha256"]
            if not target.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
                temporary = target.with_suffix(".partial")
                shutil.copyfile(registry / source, temporary)
                temporary.replace(target)
                seeded += 1

    print(
        json.dumps(
            {
                "registry_commit": commit,
                "recipe": str(recipe_path),
                "inventory": str(inventory_path),
                "catalog": str(registry / "datasets" / "catalog.json"),
                "cache_root": str(cache),
                "inventory_files": len(items),
                "seeded": seeded,
                "tables": [table["dataset_id"] for table in recipe["tables"]],
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
