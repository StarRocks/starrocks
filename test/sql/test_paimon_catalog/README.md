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
- `assert_paimon_global_index_trace(query, required, forbidden)`: checks Paimon global index path evidence (such as `PaimonGlobalIndex.ANN: applied`) from a single planning run.

## Offline Fixture Generators (`datagen/`)

Regenerate or verify immutable fixtures offline when needed (requires JDK 17+ / built FE with Paimon 2.0.0):

```bash
# Global index fixture
python3 test/sql/test_paimon_catalog/datagen/run_global_index_fixture.py \
  --classpath "$PAIMON_FIXTURE_CLASSPATH" --output "$FIXTURE_ARTIFACT" --java-home "$FIXTURE_JDK"

# Vector ANN global index fixtures
python3 test/sql/test_paimon_catalog/datagen/run_global_index_fixture.py \
  --java-source test/sql/test_paimon_catalog/datagen/GenerateAnnGlobalIndexFixture.java \
  --java-class GenerateAnnGlobalIndexFixture --classpath "$PAIMON_ANN_CLASSPATH" \
  --output /tmp/paimon-ann-fixtures

# Signed INT96 fixture (also requires PyArrow for the Parquet sample)
python3 be/test/formats/parquet/test_data/gen_int96_signed_nanoseconds.py
javac -cp 'fe/fe-server/target/lib/*' -d "$FIXTURE_CLASSES" test/sql/test_paimon_catalog/datagen/GenerateInt96Fixture.java
java -cp "$FIXTURE_CLASSES:fe/fe-server/target/lib/*" GenerateInt96Fixture \
  "$NEW_FIXTURE_WAREHOUSE" be/test/formats/parquet/test_data/column_converter/int96_signed_nanoseconds.parquet

# NULL STRUCT + VARIANT fixture
javac -proc:none -cp 'fe/fe-server/target/lib/*' -d "$FIXTURE_CLASSES" test/sql/test_paimon_catalog/datagen/GenerateStructParentNullFixture.java
java -cp "$FIXTURE_CLASSES:fe/fe-server/target/lib/*" GenerateStructParentNullFixture "$NEW_FIXTURE_WAREHOUSE"
```

## Vector ANN Global Index fixtures

`test_paimon_global_index_ann` reads `ann_bruteforce_v1` and `ann_diskann_v1` from `${storage_root}/ci_catalog_test_data/paimon/paimon_test.db/` using `create_catalog` and the configured storage backend. CI uses the existing OSS fixtures. For a local backend, stage both fixtures under the same path relative to `${storage_root}`. Both tables use snapshot 3 and schema 0, with two vector shards and three BTree ranges on `filter_key` crossing vector shard boundaries so filtered Top-N exercises row ID translation between the two indexes.

To reproduce the fixtures locally, set `PAIMON_ANN_CLASSPATH` to include `paimon-bundle` and `paimon-lumina` 2.0.0, `lumina-jni` 0.4.0, and their runtime dependencies (including Hadoop for Parquet writes), then run `run_global_index_fixture.py` as shown above. The runner verifies rows and index coverage in both the generated and relocated warehouses and records file paths, sizes, and SHA-256 hashes in `fixture-manifest.json`.

Run the case from `test/` against the configured fixtures. Each participating BE/CN must load the Paimon C++ plugin `libpaimon_lumina_index.so` and its runtime `liblumina.so` (included in Rocky 9 / Ubuntu `glibc >= 2.34` prebuilt packages; omitted in CentOS 7 packages). The case runs in `off` and `auto` modes: on Lumina-enabled builds it checks ordered results, requires `PaimonGlobalIndex.ANN: applied` on indexed queries, and checks native `INDEXED_SPLIT` readback; on builds without Lumina (such as CentOS 7), `auto` mode falls back to ordinary scans for all ordered queries and the trace/reader assertions ignore `Paimon Lumina indexer is unavailable` fallbacks.
