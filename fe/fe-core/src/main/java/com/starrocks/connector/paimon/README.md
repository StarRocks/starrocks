# Paimon reader routing

## Verified baseline

Capability investigation: **2026-10-15**. Selector and integration validation:
**2026-10-16**. Original implementation reference: StarRocks commit `c8f4807692d`.
Explicit-mode precedence and system-table probes were rechecked on **2026-10-19**.
Selector refactoring and local regression were rechecked on **2026-10-21**.

| Component | Version / source |
| --- | --- |
| paimon-cpp | `0.4.0`; prebuilt packages from [starrocks-thirdparties](https://github.com/StarRocks/starrocks-thirdparties/releases/tag/paimon-cpp-0.4.0), pinned in [vars-x86_64.sh](../../../../../../../../../thirdparty/vars-x86_64.sh) / [vars-aarch64.sh](../../../../../../../../../thirdparty/vars-aarch64.sh) (Rocky 9 / Ubuntu, with Lumina) and [vars-centos7-x86_64.sh](../../../../../../../../../thirdparty/vars-centos7-x86_64.sh) / [vars-centos7-aarch64.sh](../../../../../../../../../thirdparty/vars-centos7-aarch64.sh) (CentOS 7, without Lumina) |
| Java Paimon / fixture writer | `2.0.0`, pinned in [fe/pom.xml](../../../../../../../../pom.xml) |

These findings apply to this dependency combination and the tested fixtures.
Updating this document's date alone does not extend that verification to a new version.

## Responsibilities and precedence

[PaimonReaderSelector](PaimonReaderSelector.java) chooses a reader and a reason for
each split. [PaimonScanNode](../../planner/PaimonScanNode.java) constructs scan ranges:

| Reader | Task sent to BE | Execution |
| --- | --- | --- |
| `STARROCKS` | Raw file ranges and optional deletion files | SR Parquet/ORC scanners |
| `NATIVE` | Binary Paimon split | paimon-cpp; Arrow batches converted to SR chunks |
| `JNI` | Java-serialized split and predicates | Java Paimon SDK through JNI |

Selection order:

Unsupported split protocols are rejected before mode selection. In particular,
IndexedSplit wrapping FallbackDataSplit cannot preserve row ranges through either
Java 2.0.0 or CPP 0.4.0 serialization, even when `isFallback()` is false.

1. Explicit JNI is final for supported split protocols. The legacy
   `paimon_force_jni_reader` setting is equivalent to JNI and overrides NATIVE/AUTO.
   Unsupported JNI columns fail rather than switching readers.
2. Every other mode first selects compatible SR raw files.
3. When raw files are unsuitable, AUTO and explicit NATIVE share the same native
   compatibility checks. AUTO selects native or JNI; explicit NATIVE reports a
   planning error if those checks select JNI.
   IndexedSplit never uses raw files. Append-only indexed splits remain eligible
   for native; primary-key indexed splits use JNI in AUTO because CPP's primary-key
   reader requires DataSplit. Explicit NATIVE reports `PRIMARY_KEY_INDEXED_SPLIT`.

Native compatibility failures are planning errors for explicit NATIVE. AUTO can
fall back only if JNI supports the selected columns. Native execution failures do
not retry through JNI.

FallbackDataSplit resolves the fallback branch's schema before selection. If its
logical row type differs from the main branch, AUTO conservatively uses JNI;
explicit NATIVE reports an error. Explicit JNI stays on Java.

### System tables: library support versus SR integration

Local probes verified against CPP `0.4.0` and Java `2.0.0` libraries:

| System table | Direct CPP planning and reading | Current SR native path |
| --- | --- | --- |
| `snapshots`, `schemas`, `options`, `files`, `manifests` | Nonempty reads succeeded, with row counts matching Java | Not supported: Java metadata splits have no compatible binary serialization |
| `branches` | Read succeeded, but returned the main branch as an extra row versus Java | Not supported by the split protocol; results also differ |
| `tags`, `consumers` | Reader opened successfully on empty tables | No nonempty support claim; split protocol is unsupported |
| `partitions` | CPP returned `NotImplemented` | Not supported |
| `audit_log`, `binlog` | Nonempty reads succeeded; these use DataSplit | SR's selector lacks a FileStoreTable schema for these wrappers |
| `ro` | The tested fixture had no splits | Empty scan does not prove support |

CPP's own planner can produce SystemTableSplit for metadata tables, but
`Split::Serialize`/`Deserialize` only handle data/index split protocols. SR plans
in Java and sends splits to BE; direct CPP library reads do not establish support
for that path. AUTO therefore keeps these metadata tables on JNI, while explicit
NATIVE reports the unsupported condition. Java reader probes also verified an
IndexedSplit query included both indexed and not-yet-indexed matching rows.

## Capability boundaries

The native checks below apply after the raw-file fast path is ruled out.
"Conservative" means metadata cannot prove the actual values are safe; it does
not mean every value or conversion fails. AUTO and explicit NATIVE apply the
same conservative timestamp, nullable MAP-key and schema-conversion checks.

| Condition | Boundary and routing policy |
| --- | --- |
| Raw-file fast path | Parquet/ORC with compatible selected field IDs, names and types. BLOB, timestamp precision above 6, and ORC timestamp/TIME projections skip this path. Renames and drop/re-add with a different field ID require SDK handling. |
| File formats | Native supports Parquet, ORC, Avro and BLOB. JSON/CSV/TEXT use JNI in AUTO. Check actual files and current/historical schema format options. |
| Whole-schema & type checks | `MULTISET` and non-`{0, 3, 6, 9}` timestamp precisions in current or historical schemas block native, even if unselected. `TIME` and `VECTOR` only block native when selected/merge-required, used as primary-key/sequence comparator fields on either the main or fallback branch (even on raw-convertible splits), or when Avro files are read (since `AvroFileBatchReader` parses full file schemas). JNI fallback does not imply SR supports selecting that type; selected MULTISET is rejected by FE. |
| Primary-key tables | Fixed and dynamic buckets, including `bucket=-1`, were tested for reads. Bucket mode alone is not a JNI criterion. This does not establish native write support. |
| Merge semantics | Deduplicate, first-row, partial-update and aggregation were tested. Required aggregates depend on the selected fields, primary keys, sequence dependencies and file layout. `paimon-cpp` 0.4.0 unlocks native `product`, `collect` (non-binary elements), `merge_map` (non-binary keys), `nested_update` (with native-comparable `nested-sequence-field` types) and `hll_sketch` alongside `sum`, `min`/`max` (excluding `BOOLEAN`), `bool_or`, `bool_and`, `listagg` and `*_value`; `theta_sketch` (since `UpdateSketch` bytes fail native compact decoding), binary `collect`/`merge_map` (Java `byte[]` reference equality vs native value equality), and other or type-mismatched functions fall back to JNI (`MERGE_FUNCTION`). |
| Legacy raw-convertible files | Missing delete-row counts can still trigger the native merge reader. Raw-convertible alone does not prove SDK reads need no merge. |
| Schema evolution | AUTO accepts unchanged types, integral widening and FLOAT-to-DOUBLE. Other changes conservatively use JNI. Tests found nested evolution failures and scalar conversion differences; ordinary nested reads without evolution were also tested. |
| Deletion vectors | Both 32-bit and `bitmap64` deletion vectors are natively supported in `paimon-cpp` 0.4.0. |
| ORC legacy TIMESTAMP_LTZ | Native can fail while initializing an unselected historical field. Check both current and historical legacy options and the file schema. |
| SDK timestamps | Precisions `0`, `3`, and `6` (for both `TIMESTAMP` and `TIMESTAMP_LTZ`, after fixing negative fractional Arrow conversion) run natively on ORC (`orc.timestamp-ltz.legacy.type=false`) and Avro. Selected or merge-required timestamps on non-raw Parquet splits fall back to JNI (`TIMESTAMP`) because `paimon-cpp` 0.4.0 `ParquetReadTypeAdapter` can mis-scale legacy `INT96` values, while eligible raw Parquet reads at precision <= 6 stay on `STARROCKS` (`RAW_FILES`). Precision `9` (Arrow nanosecond overflow outside 1677-2262) and non-`{0, 3, 6, 9}` precisions always fall back to JNI (`TIMESTAMP`). |
| Nullable MAP keys | ORC/Avro can contain NULL keys that fail native-to-SR conversion. AUTO conservatively uses JNI for relevant fields; non-nullable keys and Parquet are not rejected by this rule. |
| BLOB / VARIANT | Selected BLOB requires native. JNI rejects selected BLOB/VARIANT, including nested occurrences. Excluding those columns may permit JNI; an impossible combination fails planning. |

Merge dependencies are included in compatibility checks, not just output columns.
Every ordering field in a comma-separated sequence-group key is included, along
with transitive sequence-group dependencies.
Nested access paths are currently checked conservatively using the selected
top-level Paimon types.

## Evidence and diagnostics

- [PaimonReaderSelectorTest](../../../../../../test/java/com/starrocks/connector/paimon/PaimonReaderSelectorTest.java):
  24 tests for selection, compatibility reasons, historical schemas and wrappers.
- [PaimonScanNodeTest](../../../../../../test/java/com/starrocks/planner/PaimonScanNodeTest.java):
  11 tests for task construction, serialization, routing and partition tracking.
  Together with PaimonSplitUtilsTest, the 36 related FE tests passed on 2026-10-21.
- [SQL suite](../../../../../../../../../test/sql/test_paimon_catalog/README.md):
  40 static cases covering results, FE routing and native BE profiles.
- Additional local validation used 460 small, nonempty fixture tables and passed
  1,837 checks: full rows, ID projection, counts, and routing/profile checks.
  This includes three expected MULTISET analysis rejections. These temporary
  generators and fixtures are not a checked-in or continuously run CI suite.
- The refactored selector was compared with the original selector across 1,025 split/projection
  combinations and 4,100 mode checks, including unspecified mode. AUTO/JNI reader
  choices were unchanged; explicit NATIVE follows the updated raw-file and shared
  compatibility policy. These are planning checks, not SQL result checks.
- Additional reads across 62 existing local tables passed 453 checks, comparing
  AUTO/NATIVE results with JNI and checking reader traces or expected NATIVE
  rejections. This includes fallback branches, historical schemas, bitmap64 DV,
  timestamps, and separate MAP-size/key/value projections on merged primary keys.

From the repository root, run the related FE tests:

```bash
./run-fe-ut.sh -j 24 --test \
  'com.starrocks.connector.paimon.PaimonReaderSelectorTest,com.starrocks.planner.PaimonScanNodeTest,com.starrocks.connector.paimon.PaimonSplitUtilsTest'
```

`TRACE VALUES EXTERNAL` exposes
`Paimon.metadata.reader.<table>.selectionReason.<REASON>`, reader counts/bytes,
and the `<table>.selectPaimonReader` timing scope. FE routing is planning evidence;
verify actual native execution with the BE `PaimonNativeReader` profile on a
nonempty scan. Empty scans do not establish reader support.

Unverified combinations remain outside this snapshot, including arbitrary
cross-branch schema/option combinations and specialized index wrappers. Static
fixtures do not establish live write, cache invalidation or refresh behavior.

## When dependencies or routing change

Recheck the affected native source paths and conversion code, reproduce the
boundary with Java reference results, and add a focused regression test before
relaxing a guard. Run result, projection, predicate and actual reader-path checks
for the affected layouts. Update this baseline, capability table and user-facing
`paimon_reader_mode` documentation with the same change.
