#!/usr/bin/env python3
# Generates empty_row_group_{head,middle,tail}.parquet: one INT32 column `c1` holding 0..39 in four row groups of 10
# rows, plus an empty row group (num_rows = 0) at the head, in the middle or at the tail of the file.
# An empty row group has no data page, so its data_page_offset is 0. Usage: python3 gen_empty_row_group.py
import pyarrow as pa
import pyarrow.parquet as pq

schema = pa.schema([pa.field("c1", pa.int32())])
for name, groups in {
    "head": [0, 10, 10, 10, 10],
    "middle": [10, 10, 0, 10, 10],
    "tail": [10, 10, 10, 10, 0],
}.items():
    path = f"empty_row_group_{name}.parquet"
    with pq.ParquetWriter(path, schema, compression="NONE") as writer:
        first = 0
        for num_rows in groups:
            writer.write_table(pa.table({"c1": list(range(first, first + num_rows))}, schema=schema))
            first += num_rows
    meta = pq.ParquetFile(path).metadata
    print(path, [(meta.row_group(i).num_rows, meta.row_group(i).column(0).data_page_offset)
                 for i in range(meta.num_row_groups)])
