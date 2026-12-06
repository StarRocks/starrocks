# Paimon catalog tests

From `test/`, run `python3 run.py -d sql/test_paimon_catalog -v`.
Configure the shared OSS bucket and credentials in `conf/sr.conf`. The BE needs
paimon-cpp.

## Test data

These cases read fixed tables from
`oss://${oss_bucket}/ci_catalog_test_data/paimon/paimon_test.db/`:
`scalar_types`, `variant_basic`, `image_blob`, `image_blob_desc`,
`image_blob_view`, and `pk_merge_v1`, plus:

| Additional table | Fixed data layout |
| --- | --- |
| `partitioned_v1` | Two string partitions and a NULL partition |
| `schema_evolution_v1` | Old/new files after rename, INT-to-BIGINT widening, drop/add |
| `nested_types_v1` | ARRAY, MAP, ROW and nested ARRAY, including empty/NULL values |
| `empty_v1` | No snapshots; never written |
| `empty_deleted_v1` | Snapshots containing inserts followed by deletion of all rows |
| `pk_sequence_v1` | Delete/reinsert and repeated updates across three commits |
| `writer_refresh_v1` | Final snapshot after an external update/insert |
| `append_parquet_v1`, `append_orc_v1` | Identical append-only rows in two formats, with explicit table/column statistics |
| `file_pruning_v1` | Two files with disjoint value ranges; no published column statistics |
| `pk_{parquet,orc}_{unmerged,compacted}_v1` | Identical merged rows before/after physical compaction, with explicit statistics |
| `append_avro_v1` | Avro append-only rows, including NULL values |
| `pk_{deduplicate,first_row,partial_update,aggregation}_{parquet,orc,avro}_v1` | Three write commits per table; first-row is compacted, other engines retain unmerged files |
| `global_index_v1` | Two rows with a B-tree global index and one later row outside index coverage |
| `global_index_full_v1` | Nine rows in three partitions, with complete BTree indexes on `id` and `tag` |
| `ann_bruteforce_v1`, `ann_diskann_v1` | 512 rows per table, with two vector shards and three BTree ranges on `filter_key` |
| `pk_dv_{parquet,orc,avro}_v1` | 1,000 initial rows followed by update/delete/insert; actual deletion vectors retained |

The reader-boundary cases additionally use these fixed tables:

| Table | Boundary |
| --- | --- |
| `reader_json_v1`, `reader_per_level_v1` | JSON data files and an unsupported per-level format configuration |
| `reader_aggregate_product_v1` | Unsupported native `product` aggregation uses JNI |
| `reader_timestamp9_v1`, `reader_orc_legacy_v1` | Nanosecond timestamps and legacy ORC timestamp encoding |
| `reader_struct_parent_null_v1` | 8,192 rows with NULL ancestor ROWs, SQL NULL and VARIANT null; two overlapping primary-key files require SDK reads |
| `reader_int96_signed_nanos_v1` | TIMESTAMP(6) columns backed by legacy Parquet INT96 with signed negative nanoseconds, positive timestamps and NULLs |
| `reader_pk_nullable_map_orc_v1`, `reader_nullable_map_avro_v1` | Nullable MAP keys on SDK reads; the ORC table retains unmerged primary-key files |
| `reader_schema_cast_v1` | INT-to-STRING evolution outside native compatibility rules |
| `reader_bitmap64_dv_v1` | Real bitmap64 DV files plus INT-to-STRING evolution, preventing raw-file bypass of the SDK check |
| `reader_fallback_same_v1`, `reader_fallback_json_v1`, `reader_fallback_schema_v1` | Matching schemas, incompatible fallback format, and schema mismatch rejection |
| `reader_mixed_partitions_v1` | One scan reads a Parquet partition with raw files and an Avro partition with native |
| `reader_partial_groups_v1`, `reader_partial_retract_v1` | Independent sequence groups, composite ordering, late older updates, and field-level retraction |
| `reader_partial_delete_v1`, `reader_partial_ignore_delete_v1` | Partial-update whole-row removal and ignored deletes; NULL updates preserve prior fields |

The persistent warehouse is `oss://${oss_bucket}/ci_catalog_test_data/paimon/`. Upload the
complete `paimon_test.db` directory before running these cases, preserving all
schema, snapshot, manifest and data files:

```text
ci_catalog_test_data/paimon/
├── paimon_test.db/          # Persistent reader fixtures
│   ├── scalar_types/
│   ├── pk_merge_v1/
│   └── ...
└── tmp/
    └── <case-UUID>/        # Temporary DDL and INSERT warehouses
```

Do not add a `warehouse/` directory between `paimon/` and `paimon_test.db/`.
In the existing `[.oss]` subsection under `[env]` in `conf/sr.conf`, configure:

```ini
[env]
  [.oss]
    oss_bucket = starrocks-ci-test
    oss_endpoint = oss-ap-southeast-1.aliyuncs.com
    oss_region = ap-southeast-1
    oss_ak = <access-key-id>
    oss_sk = <access-key-secret>
```

Use an endpoint reachable from both FE and BE. CI supplies its own OSS settings;
keep credentials out of committed files. The original six fixtures originate from
[starrocks-testing-data](https://github.com/StarRocks/starrocks-testing-data/tree/4bce0eac1a87b23982561b7c53636d125e13abf2/catalog/paimon).

Fixture-based cases create unique Catalog names and drop only those Catalogs when finished.
They do not upload, modify or delete the shared data. An early failure may leave
a Catalog requiring cleanup. Tests that generate or modify data must use a
separate `oss://${oss_bucket}/ci_catalog_test_data/paimon/tmp/${uuid0}/` warehouse.
Temporary writes use the configured writable bucket, and cleanup must stay inside
the case UUID directory. The `tmp/` prefix does not automatically expire objects.
See [T/test_paimon_reader_modes](T/test_paimon_reader_modes) for an example.

`test_paimon_hms_files` also needs HiveServer2 and the Hive metastore. It creates a unique
temporary Hive database using HiveServer2, then registers the existing `pk_merge_v1` fixture
directly in HMS as an external Paimon table. This avoids requiring Paimon classes on the
HiveServer2 classpath. The case reads `$files` through an HMS Paimon catalog with the JNI
reader. Cleanup drops only the external table metadata and temporary database, leaving the
fixture data untouched.
For local HDFS runs, override `paimon_hms_prefix`, `paimon_hms_warehouse`, and
`paimon_hms_fixture_location` in a private SQL-tester config. This SQL test checks the
end-to-end path; the Java compatibility tests exercise the Hive/Thrift dependency failure.

## DDL tests

`T/test_paimon_catalog_ddl` creates and drops native databases and tables through SQL.
Each case uses its own
`oss://${oss_bucket}/ci_catalog_test_data/paimon/tmp/${uuid0}/` filesystem warehouse;
the configured OSS credentials need write/delete permission there. INSERT cases
use the same helper and temporary root.
Set `paimon_ddl_warehouse_root` under `[replace]` in a private config to use a personal
OSS prefix instead of the default CI prefix. The case UUID is appended to that root.
The cases do not use or change the persistent fixtures. A second Catalog reads the
native `$schemas` system tables to verify persisted column comments, scalar and nested
types, primary keys, partitions and inferred NOT NULL constraints. Key cases cover
property-based composite keys, whitespace/case normalization, matching and conflicting
SQL/property declarations, and missing/duplicate key references. Rejected partition
expressions and invalid/unsupported options must leave no native table behind. Existing DESC nullability conversion is not used
as evidence of native nullability.

For local execution, add `paimon_ddl_local_warehouse_root` under `[replace]` in a
private SQL-tester config and pass it with `--config`. This selects a local filesystem
warehouse without OSS credentials. The absolute directory must be visible at the same
path to the test runner, FE and BE. Each case creates its own UUID subdirectory.
Cases skip if neither local storage nor OSS credentials are configured. CLEANUP
blocks drop the temporary SQL objects even after an assertion fails. Empty warehouse
directories or OSS directory markers may remain after SQL cleanup.
Run `python3 run.py -d sql/test_paimon_catalog/R/test_paimon_catalog_ddl -v`.

## Distributed Global Index fixture

`test_paimon_global_index_distributed` uses the immutable `global_index_full_v1`
fixture. Its Paimon 2.0.0 snapshot 5/schema 0 has nine rows, three data commits,
and six BTree files for `id` and `tag`. Both fields cover the row-ID ranges
`[0,2]`, `[3,5]`, `[6,8]`. The generator verifies the data and index manifests,
actual BTree candidates, residual filtering, empty matches and partition pruning.
The existing `global_index_v1` remains the partial-coverage fallback fixture.

Generate and verify the complete table locally with JDK 17 or later and a Paimon
2.0.0 bundle plus its dependencies. Set `FIXTURE_JDK` to the JDK installation
directory, `PAIMON_FIXTURE_CLASSPATH` to the Java classpath, and `FIXTURE_ARTIFACT`
to a new local directory outside the repo.

```bash
python3 test/sql/test_paimon_catalog/datagen/run_global_index_fixture.py \
  --classpath "$PAIMON_FIXTURE_CLASSPATH" --output "$FIXTURE_ARTIFACT" \
  --java-home "$FIXTURE_JDK"
```

The driver compiles the committed Java source and starts separate JVMs to generate
and verify `warehouse/`, then verifies a copy in `relocated-warehouse/`. Every
verification must preserve all relative file names, sizes and SHA-256 hashes.
`fixture-manifest.json` records the fixture name, SDK version, snapshot, schema and
file inventory alongside the two warehouses. Keep the manifest with the published
artifact for provenance. Upload the complete table directory under
`warehouse/paimon_test.db/global_index_full_v1/`, preserving its layout.

The lifecycle driver also accepts `--java-source` and `--java-class`. The ANN
fixtures use a dedicated generator/verifier with the same `generate` and
`verify` commands. A successful verifier emits exactly one tab-separated line
`FIXTURE_MANIFEST`, fixture name, Paimon version, snapshot ID and schema ID.
Fixture-specific index counts, shard layout and query oracles belong to that Java
verifier. SQL cases can share `assert_paimon_global_index_trace(query, required,
forbidden)` to check path evidence from a single planning run. ANN cases must
require `PaimonGlobalIndex.ANN: applied` and validate score ordering, limit/offset
and filtering semantics with their own expected results.

Before enabling or merging the distributed SQL case, a maintainer with publication
authority must upload the complete immutable fixture into the community CI OSS
warehouse and verify its checksums. The CI identity must then read it from both
FE and Linux BE/CN using the same StarRocks build. The selected test fails if the
fixture is missing or unreadable. Run both result and path checks after publication.

```bash
cd test
python3 run.py -d sql/test_paimon_catalog -l \
  --file_filter 'test_paimon_global_index(_distributed)?$'
python3 run.py -d sql/test_paimon_catalog -v \
  --file_filter 'test_paimon_global_index(_distributed)?$'
```

Offline verification proves the Java fixture and its relocation. The release gate
also requires actual distributed TRACE evidence, Native/JNI routing, Native BE
Profile, final partition-limit behavior and SQL results on the community cluster.
The SQL cases create UUID Catalogs and clean up only those Catalogs, while restoring
changed session settings. Their fixture data stays read-only.

## Vector ANN Global Index fixtures

`test_paimon_global_index_ann` reads `ann_bruteforce_v1` and `ann_diskann_v1` from
`oss://${oss_bucket}/ci_catalog_test_data/paimon/paimon_test.db/` using the suite's OSS settings.
Both tables use snapshot 3 and schema 0. Their BTree ranges cross vector shard boundaries
so filtered Top-N exercises row ID translation between the two indexes.

To reproduce the fixtures locally, set `PAIMON_ANN_CLASSPATH` to include `paimon-bundle` and
`paimon-lumina` 2.0.0, `lumina-jni` 0.4.0, and their runtime dependencies, including Hadoop
for Parquet writes. With a JDK on `PATH`, run from `test/` and use a new output directory.

```bash
python3 sql/test_paimon_catalog/datagen/run_global_index_fixture.py \
  --java-source sql/test_paimon_catalog/datagen/GenerateAnnGlobalIndexFixture.java \
  --java-class GenerateAnnGlobalIndexFixture --classpath "$PAIMON_ANN_CLASSPATH" \
  --output /tmp/paimon-ann-fixtures
```

The runner verifies rows and index coverage in both the generated and relocated warehouses.
Use `fixture-manifest.json` to check the relative paths, sizes, and SHA-256 hashes of the shared files.

Run the case from `test/` against the shared OSS fixtures on a BE/CN built with Paimon C++
and `PAIMON_ENABLE_LUMINA=ON`.
The case checks ordered results, requires `PaimonGlobalIndex.ANN: applied` on indexed queries,
and checks native `INDEXED_SPLIT` readback.

```bash
python3 run.py -v -d sql/test_paimon_catalog -a lumina -c 1 --skip_reruns
```

Jobs built with Lumina disabled can exclude this case with `-a '!lumina'`
or append `,!lumina` to their existing attribute filter.

## Reader assertions

### Signed INT96 fixture

`test_paimon_int96_signed_nanoseconds` reads a complete, static Paimon table.
It checks pre-epoch microseconds, a negative fractional second, a positive timestamp
and NULLs through the StarRocks raw-file reader in UTC and Asia/Shanghai, then
compares the JNI result. The TIMESTAMP(6) values have no time zone and must remain
identical in both sessions. The routing assertion is essential: a JNI-only read
would not exercise the Parquet converter being tested.

To reproduce the fixture offline, from the repository root:

```bash
# Requires PyArrow 25.0.1; regenerates the checked-in BE test file.
python3 be/test/formats/parquet/test_data/gen_int96_signed_nanoseconds.py
# Requires a built FE distribution with Paimon 2.0.0 and a compatible JDK.
javac -cp 'fe/fe-server/target/lib/*' -d "$FIXTURE_CLASSES" \
  test/sql/test_paimon_catalog/datagen/GenerateInt96Fixture.java
java -cp "$FIXTURE_CLASSES:fe/fe-server/target/lib/*" GenerateInt96Fixture \
  "$NEW_FIXTURE_WAREHOUSE" \
  be/test/formats/parquet/test_data/column_converter/int96_signed_nanoseconds.parquet
```

Set `FIXTURE_CLASSES` to a scratch class directory and `NEW_FIXTURE_WAREHOUSE` to
a new local directory. The Python generator changes the equivalent INT96 encoding
to signed nanoseconds and checks the decoded values. The Java generator commits
that file through the Paimon API, creating schema, manifests and a snapshot, and
independently verifies all five rows using the Java reader. Fixture publication
copies the entire `paimon_test.db/reader_int96_signed_nanos_v1/` directory into the
shared warehouse, preserving its layout. Do not upload only the Parquet file or
overwrite the existing shared fixture during test execution.

### Routing helpers

After creating the catalog as in that example, add
these statements to a T file:

```sql
set paimon_reader_mode = 'native';
[ORDER]select id, amount, note from paimon_readers_${uuid0}.paimon_test.pk_merge_v1 order by id;
function: assert_paimon_reader("select id, amount, note from paimon_readers_${uuid0}.paimon_test.pk_merge_v1 order by id", "pk_merge_v1", "native")
function: assert_paimon_native_profile("select id, amount, note from paimon_readers_${uuid0}.paimon_test.pk_merge_v1 order by id")
```

- `assert_paimon_reader(query, table, expected)` checks FE routing with
  `TRACE VALUES EXTERNAL`. Use the table name without the catalog/database prefix.
  The expected reader must have a positive counter; the other readers must have
  zero counters. Missing counters or mixed routes fail the assertion.
- `assert_paimon_readers(query, table, expected, reasons="")` checks a complete
  comma-separated reader set, such as `"starrocks,native"`, and optional positive
  selection reasons, such as `"RAW_FILES,NATIVE_SUPPORTED"`. Unexpected readers,
  absent expected readers, and missing or zero reason counters fail the assertion.
- `assert_paimon_native_profile(query)` executes the query with synchronous
  profiling and requires a BE `PaimonNativeReader` section. Use it when expecting
  paimon-cpp execution. It restores the previous profile settings afterward.

| `expected` | Reader |
| --- | --- |
| `native` | paimon-cpp |
| `jni` | Java Paimon reader |
| `starrocks` | StarRocks native file reader |

For `paimon_reader_mode = 'auto'`, specify the reader expected for the fixture:
`starrocks` for `scalar_types`, or `native` for `pk_merge_v1`. There is no `auto`
assertion value. Use a query that scans actual data; an empty scan may have no
positive reader counter or reader profile section.

Each helper runs an additional query and returns `None` on success; its R-file
result block therefore contains `None`. Keep the ordinary SELECT and its expected
rows to verify results as well as the reader path.

## Coverage

| Cases | Coverage |
| --- | --- |
| `catalog_ddl` | Database/table lifecycle, IF [NOT] EXISTS, non-cascading FORCE, persisted comments and scalar/nested types, SQL/property composite keys and declaration consistency, implicit/explicit nullability, rejected defaults/partitions/options and failure cleanup |
| `filesystem_catalog`, `reader_modes` | Scalar, NULL, VARIANT, BLOB and reader routing/profile |
| `scalar_predicates` | Projection order, NULL logic, decimals, date/time, Unicode, compound predicates, aggregates and LIMIT |
| `primary_key_merge`, `primary_key_sequence` | Update/delete, reinsert, repeated updates, NULL replacement across Parquet/ORC/Avro, and predicates on obsolete values |
| `partition_pruning` | Equality, IN and NULL partition filters, with EXPLAIN partition counts |
| `schema_versions` | Mixed-schema files after rename, widening, drop/add; projection and filters |
| `nested_types_*`, `map_size_native` | ARRAY/MAP/ROW, nested ARRAY, empty/NULL values, subfield projection and map-size pruning |
| `struct_parent_null` | NULL ancestor ROWs around VARIANT, full/pruned projections, predicates, chunk boundaries, NATIVE/AUTO routing and native profile |
| `empty_table_*`, `empty_after_delete` | No-snapshot empty tables and all-deleted tables |
| `writer_snapshot` | Final rows from an independent Paimon writer update/insert |
| `predicate_pushdown` | Actual TRACE predicates, file pruning, typed literals, unsupported/partially supported predicates and final rows |
| `file_formats` | Parquet/ORC/Avro append-only results and reader routes |
| `parquet_compaction`, `orc_compaction` | Two L0 files versus one compacted file; final rows, predicates, aggregates and AUTO route |
| `statistics_append_only`, `statistics_primary_key` | Planner metadata source, row count, min/max, NULL fraction and NDV; missing-statistics fallback |
| `reader_fallback`, `reader_compatibility` | FILE/VARIANT routing and ordinary-table compatibility fallback, with reader reasons, final rows, and explicit NATIVE rejection |
| `fallback_branches`, `mixed_readers` | Real branch snapshots, main-only scans, schema mismatch rejection, and mixed raw/native execution without missing or duplicate rows |
| `partial_update_groups` | Independent/composite sequence groups, projection excluding sequence columns, field-level retract, whole-row removal, and ignored delete |
| `merge_first_row`, `merge_partial_update`, `merge_aggregation` | Parquet/ORC/Avro merge semantics, NULLs, aggregates and routing; deduplicate cases are in `primary_key_merge` |
| `global_index` | Indexed-only, unindexed-only, and mixed matches under FULL search, with explicit INDEXED_SPLIT reason assertions; forced JNI stays on Java |
| `system_table_routing` | Snapshot/schema system tables use JNI in AUTO/JNI; explicit NATIVE reports the unsupported split protocol |
| `deletion_vectors` | Parquet/ORC/Avro × NATIVE/JNI/AUTO; deleted and superseded rows excluded from results, predicates and aggregates |

Case names have the `test_paimon_` prefix. Scalar, partition, evolution, empty,
nested and primary-key cases cover NATIVE, JNI and AUTO. Mode-specific files let
other readers run even when one reader fails. Expected results describe correct
behavior; errors are not accepted as golden results.

The merge-engine and deletion-vector matrices use one case per format. AUTO runs
the full result checks; explicit NATIVE and JNI retain representative result and
routing checks. Compatible raw-file reads use the StarRocks file reader under both AUTO and
NATIVE. Cases requiring the Paimon SDK also check native execution through the BE
`PaimonNativeReader` profile. Global-index and system-table mode checks share one
case each.

AUTO prefers compatible StarRocks raw-file reads, then compatible paimon-cpp reads,
and otherwise selects JNI. Explicit JNI, including `paimon_force_jni_reader=true`,
is preserved for all split types. Explicit NATIVE first permits compatible SR
raw-file reads, then applies the same native compatibility checks as AUTO. It
reports unsupported reads instead of switching to JNI. AUTO uses JNI for metadata system-table splits and native for
compatible global-index splits.
See the [reader routing README](../../../fe/fe-core/src/main/java/com/starrocks/connector/paimon/README.md)
for the verified versions, compatibility boundaries and fallback reasons.

The merge fixtures distinguish full-row replacement from partial updates using
NULL inputs. Aggregation covers `sum` and `max`; first-row covers the compacted
result. The boundary cases extend this with `product` fallback, independent/composite
sequence groups, and representative delete policies; they do not cover every option combination. The global-index fixture checks FULL mode includes rows
written after index creation; these cases do not build or refresh indexes at runtime.

Run the reader assertion helper tests from `test/` with
`python3 -m unittest lib.test_paimon_fixture -v`.

Fixture table mutations happen during offline data preparation. The DDL cases above
mutate only their isolated warehouses. Schema evolution and writer-snapshot cases read already prepared
files; they do not test live cache invalidation or schema refresh. This suite does
not require a writer JDK/classpath or a Spark/Flink environment.

The additional tables were generated and verified with the Paimon 2.0.0
Java API. The existing five imported tables have unknown original generator
versions; `pk_merge_v1` has its
[original generator](https://github.com/StarRocks/starrocks-testing-data/blob/4bce0eac1a87b23982561b7c53636d125e13abf2/catalog/paimon/datagen/README.md).

## NULL STRUCT fixture

`test_paimon_struct_parent_null` reads `reader_struct_parent_null_v1` through
paimon-cpp. Its 8,192 rows repeat eight patterns: ordinary values, a NULL outer
ROW, a NULL nested ROW, SQL NULL VARIANT fields, encoded VARIANT null, and
object/array/boolean/decimal values. Two overlapping, uncompacted primary-key
files prevent the StarRocks raw-file reader from bypassing Arrow conversion.
The Java generator verifies the final rows and rejects splits eligible for raw
reads. SQL checks full structs, pruned and unpruned subfields, NULL predicates,
aggregates, small chunks and chunk boundaries, plus NATIVE/AUTO reader selection
and the BE `PaimonNativeReader` profile. JNI does not support these VARIANT fields.

This fixture checks integration and compatibility. Ordinary SDK-generated NULL
rows can also query correctly before the fix; the BE Arrow converter tests
separately reproduce valid child buffers hidden by NULL ancestors and verify
that those buffers are ignored during conversion.

To reproduce the fixture offline from the repository root, use a compatible JDK
and a built FE distribution containing Paimon 2.0.0:

```bash
mkdir -p "$FIXTURE_CLASSES"
javac -proc:none -cp 'fe/fe-server/target/lib/*' -d "$FIXTURE_CLASSES" \
  test/sql/test_paimon_catalog/datagen/GenerateStructParentNullFixture.java
java -cp "$FIXTURE_CLASSES:fe/fe-server/target/lib/*" GenerateStructParentNullFixture \
  "$NEW_FIXTURE_WAREHOUSE"
```

Set `FIXTURE_CLASSES` to a scratch class directory and `NEW_FIXTURE_WAREHOUSE` to
a new local directory. Publish the complete generated
`paimon_test.db/reader_struct_parent_null_v1/` directory, including schema,
snapshots, manifests and data, under
`oss://${oss_bucket}/ci_catalog_test_data/paimon/paimon_test.db/`.
Do not overwrite the existing shared fixture during test execution. The SQL case
only creates and cleans up its own Catalog; it does not modify the static table.

## Statistics and layout assertions

The statistics fixtures contain explicit Paimon statistics computed from their
known final rows. These cases verify StarRocks consumes those values correctly;
they do not validate a Spark/Flink statistics collection job. The primary-key
fixtures have three live rows, while unmerged files contain six physical records.
Compaction fixtures retain the same logical rows with one three-record file.

Statistics cases enable `enable_paimon_column_statistics` and disable
`disable_table_stats_from_metadata_for_single_table` so EXPLAIN uses the metadata.
Missing column statistics are checked as unknown, not treated as exact values.
Predicate TRACE checks use the FE Paimon plan filters and actual file-pruning
counts; they do not by themselves prove BE row-group-level filter execution.

Reader compatibility tests follow the shared native compatibility funnel: explicit
NATIVE fails when those checks reject the input, including conservative timestamp
or MAP-key checks. It does not bypass those checks. Paimon 2.0 rejects differing
main/fallback logical row types before reader selection; that case expects the
schema error in AUTO, NATIVE, and JNI rather than successful JNI reads.

The legacy ORC timestamp case checks fractional microseconds and NULLs rather than
complete timestamp strings: legacy decoding depends on the reader JVM default time
zone, which is not fixed by the SQL session time zone. Routing assertions still
require `ORC_LEGACY_TIMESTAMP` and explicit NATIVE rejection.

## Native INSERT tests

`test_paimon_insert_into` creates a temporary filesystem catalog using the same
isolated warehouse helper as the DDL tests. It writes only beneath the per-case
UUID directory under `oss://${oss_bucket}/ci_catalog_test_data/paimon/tmp/`
(or the explicitly configured local warehouse).
It never writes to the shared `ci_catalog_test_data/paimon/paimon_test.db` fixtures.
Use an S3-compatible `s3://` warehouse and a same-region internal OSS endpoint
when running against OSS.

The cases cover append writes, column mapping, static partitions, empty input,
fixed buckets, primary-key full-row upserts, and nested/VARIANT values. Independent
catalogs and the JNI reader verify visibility of the committed append and
primary-key data. Every case has a `CLEANUP` block for the objects it creates.

`test_paimon_insert_overwrite` covers full, static partition, and dynamic
partition overwrites, including empty input and independent JNI readback.

`test_paimon_ctas` uses the same temporary warehouse helper and checks append
and primary-key targets, empty input, `IF NOT EXISTS`, and cleanup after a write
failure. It also covers CTAS in both directions between Paimon and
`default_catalog`.
