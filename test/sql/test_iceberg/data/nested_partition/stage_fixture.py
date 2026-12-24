# SPDX-License-Identifier: Apache-2.0
"""Stage an empty Iceberg table whose partition spec has a nested identity field."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from uuid import uuid4


def stage(storage, root):
    data = Path(__file__).resolve().parent

    def store(*args):
        subprocess.run([storage, *args], check=True, stdout=subprocess.DEVNULL)

    store("mkdir", root + "/warehouse/nested_db")
    metadata = {
        "format-version": 2,
        "table-uuid": str(uuid4()),
        "location": f"{root}/warehouse/nested_db/nested_part",
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 4,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": True, "type": "int"},
                {"id": 2, "name": "s", "required": False, "type": {
                    "type": "struct",
                    "fields": [
                        {"id": 3, "name": "a", "required": True, "type": "int"},
                        {"id": 4, "name": "b", "required": False, "type": "string"},
                    ],
                }},
            ],
        }],
        "default-spec-id": 0,
        "partition-specs": [{
            "spec-id": 0,
            "fields": [
                {"source-id": 1, "field-id": 1000, "name": "id", "transform": "identity"},
                {"source-id": 3, "field-id": 1001, "name": "s.a", "transform": "identity"},
            ],
        }],
        "last-partition-id": 1001,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "current-snapshot-id": None,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    with tempfile.TemporaryDirectory() as directory:
        seed = Path(directory) / "nested_part.metadata.json"
        seed.write_text(json.dumps(metadata), encoding="utf-8")
        store("cp", str(seed), f"{root}/bootstrap/{seed.name}")
    for file in sorted(data.rglob("*.parquet")):
        rel = file.relative_to(data)
        store("cp", str(file), f"{root}/data/{rel}")


if __name__ == "__main__":
    stage(*sys.argv[1:])
