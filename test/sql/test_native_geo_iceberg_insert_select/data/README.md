# Iceberg v3 GEO fixture

The seven synthetic Parquet files are licensed under Apache-2.0. WKB coordinates,
types, byte orders and NULL/EMPTY rows are defined in `generate_inputs.py`.
The files use ZSTD and carry the same field IDs as the Iceberg schema.

| Table | Rows | Files | Purpose |
| --- | ---: | ---: | --- |
| mixed | 15 | 2 | Both GEO kinds, geometry families, both byte orders, EMPTY and NULL |
| defaults | 1 | 1 | Default CRS84 |
| explicit_g | 1 | 1 | Parquet GEOGRAPHY annotation with mixed-case CRS84 and spherical edges |
| custom_crs | 1 | 1 | Iceberg GEOMETRY with a custom CRS |
| rollback | 1025 | 2 | Multiple chunks and a LINESTRING that causes `ST_X` to fail |

Regenerate offline with JDK 17 and a built or unpacked StarRocks FE package
that contains Parquet 1.18.1. Set `FE_PACKAGE_LIB` to the absolute path of
the package's `fe/lib` directory, which contains the Parquet and Hadoop JARs.
Run these commands from this directory.

```sh
FE_PACKAGE_LIB=/path/to/starrocks/fe/lib
(
    set -eu
    out=$(mktemp -d)
    trap 'rm -rf -- "$out"' EXIT
    python3 generate_inputs.py "$out/inputs"
    java -cp "$FE_PACKAGE_LIB/*" WriteFixture.java "$out/inputs" "$out/parquet"
    for file in */*.parquet; do
        cmp "$file" "$out/parquet/$file"
    done
)
```

SQL Tester uploads the files under a per-case UUID and Iceberg commits the
metadata at runtime. The standard SQL Tester selection includes this case.
To run it on its own from `test/`, use
`python3 run.py -d sql/test_native_geo_iceberg_insert_select -v`
with `enable_experimental_geo_table=true` on the FE.
