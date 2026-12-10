# Paimon catalog tests

Run from `test/` (BE must be built with `paimon-cpp`):

```bash
python3 run.py -d sql/test_paimon_catalog -v
python3 -m unittest lib.test_paimon_fixture -v
```

See [PaimonReaderSelector README](../../../fe/fe-core/src/main/java/com/starrocks/connector/paimon/README.md) for reader compatibility rules and fallback reasons.

## Warehouse & Configuration

Persistent read-only fixtures live under `oss://${oss_bucket}/ci_catalog_test_data/paimon/paimon_test.db/`; write/DDL/INSERT cases use isolated per-case roots under `tmp/<case-UUID>/` and drop their own temporary catalogs in `CLEANUP`.

Configure `[env] -> [.oss]` in `conf/sr.conf` (CI injects its own credentials; never commit secrets):

```ini
[env]
  [.oss]
    oss_bucket = starrocks-ci-test
    oss_endpoint = oss-ap-southeast-1.aliyuncs.com
    oss_region = ap-southeast-1
    oss_ak = <access-key-id>
    oss_sk = <access-key-secret>
```

Optional overrides for private or local runs (`--config`):
- `paimon_ddl_warehouse_root` under `[replace]`: custom writable OSS prefix for DDL/INSERT cases.
- `paimon_ddl_local_warehouse_root` under `[replace]`: shared local filesystem path visible to test runner, FE, and BE (no OSS required).
- `test_paimon_hms_files` requires HiveServer2 and HMS (override `paimon_hms_prefix`, `paimon_hms_warehouse`, `paimon_hms_fixture_location` for local HDFS).

## Assertion Helpers

- `assert_paimon_reader(query, table, expected)`: checks `TRACE VALUES EXTERNAL` for a single reader (`starrocks`, `native`, or `jni`).
- `assert_paimon_readers(query, table, expected, reasons="")`: checks exact comma-separated readers (e.g. `"starrocks,native"`) and positive selection reason counters.
- `assert_paimon_native_profile(query)`: verifies the BE `PaimonNativeReader` profile section with synchronous profiling.

## Offline Fixture Generators (`datagen/`)

Regenerate or verify immutable fixtures offline when needed (requires JDK 17+ / built FE with Paimon 2.0.0):

```bash
# Global index fixture
python3 test/sql/test_paimon_catalog/datagen/run_global_index_fixture.py \
  --classpath "$PAIMON_FIXTURE_CLASSPATH" --output "$FIXTURE_ARTIFACT" --java-home "$FIXTURE_JDK"

# Signed INT96 fixture (also requires PyArrow for the Parquet sample)
python3 be/test/formats/parquet/test_data/gen_int96_signed_nanoseconds.py
javac -cp 'fe/fe-server/target/lib/*' -d "$FIXTURE_CLASSES" test/sql/test_paimon_catalog/datagen/GenerateInt96Fixture.java
java -cp "$FIXTURE_CLASSES:fe/fe-server/target/lib/*" GenerateInt96Fixture \
  "$NEW_FIXTURE_WAREHOUSE" be/test/formats/parquet/test_data/column_converter/int96_signed_nanoseconds.parquet

# NULL STRUCT + VARIANT fixture
javac -proc:none -cp 'fe/fe-server/target/lib/*' -d "$FIXTURE_CLASSES" test/sql/test_paimon_catalog/datagen/GenerateStructParentNullFixture.java
java -cp "$FIXTURE_CLASSES:fe/fe-server/target/lib/*" GenerateStructParentNullFixture "$NEW_FIXTURE_WAREHOUSE"
```
