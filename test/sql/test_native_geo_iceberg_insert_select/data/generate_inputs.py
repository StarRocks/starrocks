# SPDX-License-Identifier: Apache-2.0
"""Generate the synthetic ISO WKB input rows and Parquet schemas offline."""

import json
from pathlib import Path
import struct
import sys

POINTS = ((1.25, 2.5), (3.5, 4.25), (4.75, 2.5), (1.25, 2.5))


def wkb(kind, endian, empty=False, dx=0):
    order = "<" if endian else ">"
    header = bytes([endian]) + struct.pack(order + "I", kind)
    if empty:
        if kind == 1:
            nan = 0x7FF8000000000000
            return header + struct.pack(order + "QQ", nan, nan)
        return header + struct.pack(order + "I", 0)
    if kind == 1:
        x, y = POINTS[0]
        return header + struct.pack(order + "dd", x + dx, y)
    if kind in (2, 3):
        ring_count = struct.pack(order + "I", 1) if kind == 3 else b""
        coords = b"".join(struct.pack(order + "dd", x + dx, y) for x, y in POINTS)
        return header + ring_count + struct.pack(order + "I", len(POINTS)) + coords
    child = {4: 1, 5: 2, 6: 3, 7: 1}[kind]
    return header + struct.pack(order + "I", 1) + wkb(child, endian, dx=dx)


def generate(root):
    mixed = [(i, wkb(i, i % 2), wkb(i, 1 - i % 2, dx=1e6), wkb(i, i % 2, dx=1e6), None) for i in range(1, 8)]
    mixed += [(i + 7, wkb(i, 1 - i % 2, empty=True), wkb(i, i % 2, empty=True), None, None) for i in range(1, 8)]
    mixed.append((15, None, None, None, None))
    point = wkb(1, 0)
    rollback = [(i, point) for i in range(1, 1025)] + [(1025, wkb(2, 1))]
    datasets = {
        "mixed": (mixed[:8], mixed[8:]),
        "defaults": ([(1, point, point)],),
        "explicit_g": ([(1, point)],),
        "custom_crs": ([(1, point)],),
        "rollback": (rollback[:512], rollback[512:]),
    }
    schemas = json.loads(Path(__file__).with_name("schemas.json").read_text())
    for table, columns in schemas.items():
        directory = root / table
        directory.mkdir(parents=True)
        schema = ["message fixture {", "  required int64 id = 1;"]
        schema.extend(f"  optional binary {name} = {i};" for i, name in enumerate(columns, 2))
        (directory / "parquet.txt").write_text("\n".join(schema + ["}"]) + "\n")
        for i, rows in enumerate(datasets[table]):
            (directory / f"{i}.tsv").write_text("".join(
                str(id) + "\t" + "\t".join(v.hex() if v is not None else "" for v in values) + "\n"
                for id, *values in rows
            ))


if __name__ == "__main__":
    generate(Path(sys.argv[1]))
