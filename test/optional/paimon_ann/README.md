# Paimon ANN SQL Tester

This suite exercises a Lumina-enabled Linux x86-64 BE/CN with `PAIMON_ENABLE_LUMINA=ON` and Paimon C++ support.
Use a checkout that includes both the ANN implementation and the distributed scalar SQL suite from #84882.
Select this directory explicitly to run against an ANN-enabled cluster with the fixtures installed.

## Generate the fixtures

Use the existing fixture runner with a JDK and a classpath containing `paimon-bundle` and `paimon-lumina` 2.0.0,
`lumina-jni` 0.4.0, and their runtime dependencies, including Hadoop for Parquet writes. From `test/` run

```sh
python3 sql/test_paimon_catalog/datagen/run_global_index_fixture.py \
    --java-source sql/test_paimon_catalog/datagen/GenerateAnnGlobalIndexFixture.java \
    --java-class GenerateAnnGlobalIndexFixture \
    --classpath "$PAIMON_ANN_CLASSPATH" \
    --output /tmp/paimon-ann-fixtures
```

The runner generates `warehouse/paimon_test.db/ann_bruteforce_v1` and `ann_diskann_v1`, checks their rows and index
coverage, and verifies the same bytes from a relocated warehouse. Each table has two vector shards and three
BTree ranges with different boundaries.

## Run the case

Set `paimon_ann_warehouse` under `[replace]` in a private SQL Tester config to a warehouse URL
reachable by the FE and BE/CN. For a single-host test, use `file:/tmp/paimon-ann-fixtures/relocated-warehouse/`.
The case uses the existing `[env]` → `[.oss]` settings for catalog credentials and endpoint. For isolated
`file:` runs, provide non-secret placeholder values in that subsection so the SQL Tester component filter
selects the case. Run from `test/`.

```sh
python3 run.py --config /path/to/private-sr.conf -d optional/paimon_ann -a lumina -c 1 --skip_reruns
```

For the shared OSS warehouse, copy both table directories below
`ci_catalog_test_data/paimon/paimon_test.db/` and point `paimon_ann_warehouse` to
`oss://<bucket>/ci_catalog_test_data/paimon/`. The case reads these fixtures and drops its temporary catalog.
Keep the fixture bytes and directory names from `fixture-manifest.json`.
