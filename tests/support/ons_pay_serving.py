"""The synthetic ONS pay inputs and curation helpers of the lab's ``test_ons_pay_serving``.

``support.registry_fetch`` builds its payload from ``PAY_CSV``; ``test_ons_pay_serving`` itself,
and the ONS publication, comparison and release tests, curate and pin vintages with ``_curate``
and ``_pin``, which the lab's tests import from ``test_ons_pay_serving``. The definitions are the
lab's, unchanged; only the imports name the modules here.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_pipelines.ons_pay.curation import curate_ons_pay

COMMIT_A = "a" * 40
COMMIT_B = "b" * 40
DATASET = "ons-gross-median-weekly-pay"
SOURCE_PATH = f"datasets/{DATASET}/raw/gross-median-weekly-pay.csv"
PAY_CSV = (
    "areacd,areanm,geography,indicator,period,observation,measure,unit,lci_95,uci_95,status,notes\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,"
    "2022-04-01,100,Pounds,£,90,110,,\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,"
    "2023-04-01,110,Pounds,£,100,120,,\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,2024-04-01,,Pounds,£,,,x,\n"
    "A001,Area A,Local Authority District,Gross median weekly pay,"
    "2025-04-01,130,Pounds,£,120,140,,\n"
    "B001,Area B,Local Authority District,Gross median weekly pay,2022-04-01,200,Pounds,£,,,,\n"
    "B001,Area B,Local Authority District,Gross median weekly pay,2024-04-01,220,Pounds,£,,,,\n"
    "R001,Region A,Region,Gross median weekly pay,2023-04-01,500,Pounds,£,,,,\n"
)


def _curate(
    tmp_path: Path, *, commit: str = COMMIT_A, payload: bytes | None = None
) -> tuple[Path, dict[str, object]]:
    """Generate an actual curation receipt/tables, skipping only Git ingestion fixtures."""
    data_root = tmp_path / "curated"
    payload = PAY_CSV.encode("utf-8-sig") if payload is None else payload
    sha = hashlib.sha256(payload).hexdigest()
    storage_key = f"canonical/{DATASET}/{sha}/raw/gross-median-weekly-pay.csv"
    store = LocalBlobStore(tmp_path / "object-store")
    store.put_bytes(storage_key, payload)
    input_receipt = {
        "pipeline_name": "registry_handoff_ingestion",
        "status": "success",
        "manifest_version": 1,
        "dataset_id": DATASET,
        "run_id": f"ingestion-{commit[:8]}",
        "manifest_sha256": "1" * 64,
        "registry": {"repository": "DiogoRibeiro7/data", "commit": commit},
        "objects": [
            {
                "role": "raw",
                "status": "published",
                "source_path": SOURCE_PATH,
                "source_uri": (
                    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{commit}/{SOURCE_PATH}"
                ),
                "sha256": sha,
                "format": "csv",
                "storage_key": storage_key,
                "size_bytes": len(payload),
            }
        ],
        "source": {
            "publisher": "Office for National Statistics",
            "url": "https://example.org/ons",
            "snapshot": "synthetic-test",
            "retrieved_at": "2026-10-31",
        },
        "citation": "ONS, Synthetic gross median weekly pay",
        "license_name": "Open Government Licence v3.0",
        "license_url": "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
    }
    receipt_path = tmp_path / f"ingestion-{commit}.json"
    receipt_path.write_text(json.dumps(input_receipt), encoding="utf-8")
    result = curate_ons_pay(input_receipt=receipt_path, store=store, output_root=data_root)
    return data_root, json.loads(result.receipt_path.read_text(encoding="utf-8"))


def _pin(receipt: dict[str, object]) -> dict[str, str]:
    source = receipt["input"]
    assert isinstance(source, dict)
    return {
        "registry_commit": str(source["registry_commit"]),
        "source_sha256": str(source["source_sha256"]),
    }
