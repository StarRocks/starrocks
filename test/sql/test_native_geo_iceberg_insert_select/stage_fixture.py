# SPDX-License-Identifier: Apache-2.0
"""Stage empty Iceberg v3 metadata and immutable Parquet for SQL Tester."""

import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from uuid import uuid4


def stage(storage, root):
    if not re.search(r"/test_native_geo_iceberg_insert_select/[a-f0-9]{32}$", root):
        raise ValueError(f"Expected a SQL Tester UUID prefix: {root}")
    data = Path(__file__).resolve().parent / "data"
    schemas = json.loads((data / "schemas.json").read_text())

    def store(*args):
        subprocess.run([storage, *args], check=True, stdout=subprocess.DEVNULL)

    store("mkdir", root + "/warehouse/fixtures")
    with tempfile.TemporaryDirectory() as directory:
        for table, columns in schemas.items():
            fields = [{"id": 1, "name": "id", "required": True, "type": "long"}]
            fields.extend({"id": i, "name": name, "required": False, "type": kind}
                          for i, (name, kind) in enumerate(columns.items(), 2))
            metadata = {
                "format-version": 3,
                "table-uuid": str(uuid4()),
                "location": f"{root}/warehouse/fixtures/{table}",
                "last-sequence-number": 0,
                "last-updated-ms": 1,
                "last-column-id": len(fields),
                "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": fields}],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "current-snapshot-id": None,
                "next-row-id": 0,
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [],
            }
            seed = Path(directory) / f"{table}.metadata.json"
            seed.write_text(json.dumps(metadata), encoding="utf-8")
            store("cp", str(seed), f"{root}/bootstrap/{seed.name}")
            parquet = sorted((data / table).glob("*.parquet"))
            if not parquet:
                raise ValueError(f"No Parquet files for {table}")
            for file in parquet:
                store("cp", str(file), f"{root}/data/{table}/{file.name}")


if __name__ == "__main__":
    stage(*sys.argv[1:])
