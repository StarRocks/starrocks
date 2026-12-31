# AGENTS.md - StarRocks SQL Integration Tests

> Guidelines for AI coding agents working with SQL integration tests.
> For detailed documentation, see `test/README.md`.

## Overview

The `test/` directory contains SQL integration tests using the SQL-tester framework. These tests verify end-to-end functionality by executing SQL statements against a running StarRocks cluster.

Read [`handbook/index.md`](../handbook/index.md) first and use [`handbook/domains/sql-integration.md`](../handbook/domains/sql-integration.md) for suite selection, validation commands, and current harness gaps.

## Quick Start

### Prerequisites

```bash
# Python 3.8+
python3 --version

# Install dependencies
pip3 install -r test/requirements.txt
```

### Running Tests

```bash
cd test

# Run all tests (validate mode)
python3 run.py -v

# Run tests in specific directory
python3 run.py -d sql/test_select -v

# Run specific test file
python3 run.py -d sql/test_select/R/test_basic -v

# List tests without running
python3 run.py -l

# Record mode (generate expected results)
python3 run.py -d sql/test_select -r
```

### Configuration

Edit `test/conf/sr.conf` with your cluster info:

```ini
[mysql-client]
host = 127.0.0.1
port = 9030
user = root
password =
http_port = 8030

[replace]
url = http://${mysql-client:host}:${mysql-client:http_port}
```

## Test File Format

### T Files (Test Statements)

Location: `test/sql/*/T/`

```sql
-- name: test_basic_select
create database test_db_${uuid0};
use test_db_${uuid0};
create table t1 (c1 int, c2 string) distributed by hash(c1);
insert into t1 values (1, 'a'), (2, 'b');
select * from t1 order by c1;

CLEANUP {
drop database if exists default_catalog.test_db_${uuid0} force;
} END CLEANUP
```

### R Files (Results)

Location: `test/sql/*/R/`

```sql
-- name: test_basic_select
create database test_db_${uuid0};
use test_db_${uuid0};
create table t1 (c1 int, c2 string) distributed by hash(c1);
insert into t1 values (1, 'a'), (2, 'b');
select * from t1 order by c1;
-- result:
1	a
2	b
-- !result

CLEANUP {
drop database if exists default_catalog.test_db_${uuid0} force;
} END CLEANUP
```

## Key Features

### Variables

```sql
-- UUID for unique names
create database db_${uuid0};

-- Config variables from sr.conf
shell: curl ${url}/api/health
```

### Result Validation

```sql
-- Exact match
select 1;
-- result:
1
-- !result

-- Regex match
select version();
-- result:
[REGEX].*StarRocks.*
-- !result

-- Order-sensitive
[ORDER]select * from t1 order by c1;
-- result:
1
2
3
-- !result
```

### Skip Validation

```sql
-- Skip result check for this statement
[UC]show backends;
```

### Shell Commands

```sql
shell: echo "hello"
-- result:
0
hello
-- !result
```

### Functions

```sql
-- Call Python helper functions
function: wait_load_finish("label")
```

### Reads on an Observer FE

```sql
-- name: test_write_visible_on_other_fe @multi_fe
-- setup statements here, then once:
observer: sync;
insert into hive_cat_${uuid0}.db_${uuid0}.t values (1, 1);
observer: select count(*) from hive_cat_${uuid0}.db_${uuid0}.t;
```

Use `observer:` to run a statement on an observer FE, never on the leader or a follower. `other_fe:` is the old name and no longer runs; replace it with `observer:` where you see it.

Its reads stay on the observer (`follower_query_forward_mode` is `follower`; do not set it in an `observer:` statement). Tag the case `@multi_fe` (reading the file fails if the tag and `observer:` do not come together); sync once after the setup, never before the reads that check a change. On a cluster without an observer the statements run on the case's own FE: the case is checked, nothing across FEs is. Details: `test/README.md`, "RUN A STATEMENT ON AN OBSERVER FE".

#### When a Case Needs Another FE

Every FE keeps its own copy of the metadata and its own caches, and a non-leader FE runs some statements differently from the leader. A one-FE cluster hides bugs in both. Ask two questions about the change under test:

1. **Does a non-leader FE handle the statement differently?** A non-leader forwards DDL, DML, transaction statements and some `SHOW`s to the leader; `RedirectStatus` (`fe-core/.../qe/RedirectStatus.java`) decides which, and `LeaderOpExecutor` sends the statement with the session's catalog, database, user and session variables. If the change adds a statement, changes its `RedirectStatus`, changes what the forward carries, or adds a check or a side effect that runs only on the leader, check the statement through `observer:`.
2. **Does the change keep state that the other FEs must see?** Two kinds:
   - Metadata written to the journal (`EditLog`) and replayed on each FE: catalogs, databases, tables, partitions, MVs, users, roles and privileges, resource groups, global variables, storage volumes. Check that the replay builds the same state: write on the leader, read through `observer:`.
   - Caches that are not in the journal: external-table metadata (`CachingHiveMetastore`, `CachingIcebergCatalog`, `ConnectorMetadataCache`), statistics (`CachedStatisticStorage`), and any new in-memory cache. Check that a write or `REFRESH` on one FE invalidates the cache on the others.

If either answer is yes, add a `@multi_fe` case for the cross-FE part. If both are no, as for most changes, a one-FE case is enough: planner rules, expressions and functions, BE execution and storage formats return the same result on every FE.

Keep the one-FE checks in ordinary cases even when you add a `@multi_fe` case. The PR pipeline deploys a second FE only for a PR labeled `multi-fe`; without the label `@multi_fe` cases run on one FE and check nothing across FEs. PR CHECKER adds the label to a PR that changes a case file with an `@multi_fe` case; add it by hand to a PR that changes only code those cases cover. The inspection's Release/Ubuntu runs deploy a second FE.

### Cleanup (MUST)

The final teardown of a case (every drop of an object it created, and the removal of files it wrote) goes in the case's `CLEANUP { ... } END CLEANUP` block, never at the end of the case body. CLEANUP runs in tearDown whether the case passes or fails, so it still runs after a failed statement; its results are not checked. A drop that is itself a step of the test, such as dropping a table to re-create it under the same name, stays in the body; CLEANUP then drops whatever is left. Details: `test/README.md`, "CLEANUP".

- Put `drop table` / `drop database` / `drop catalog` in CLEANUP with `if exists`, and `force` where the statement takes it (tables, databases). Do not drop them at the end of the body.
  - On an external catalog, `force` on a table or database is recommended but optional: Hive and Iceberg take it, another connector may not. Check that the statement succeeds (CLEANUP does not check results) before relying on it.
- Use fully qualified names (`catalog.db.table`) in CLEANUP. It runs on the case's connection as the case left it, so after a failure the current catalog and database can be anything.
- Drop in reverse dependency order: tables, then databases, then catalogs. Write `set catalog default_catalog;` before dropping an external catalog you switched into.
- Remove the case's object-store prefix last: `shell: ${storage_cli} rm -rf ${storage_root}/<case_name>/${uuid0}/ > /dev/null`.
- A case that creates an external catalog or writes under `${storage_root}` MUST have a CLEANUP block.

### External Storage and Catalogs (MUST)

The object-store backend (OSS, S3, MinIO, local) is chosen in `sr.conf`, not in the case. A case MUST work unchanged on every backend:

- MUST NOT hard-code a scheme or bucket (`oss://`, `s3://`, `${oss_bucket}`), a storage tool (`ossutil64`, `aws s3`, `mc`), or credentials (AK/SK, `${oss_ak}`, `${oss_sk}`, `aliyun.oss.*`, `aws.s3.access_key`, `aws.s3.secret_key`, `aws.s3.endpoint`).
- Paths: `${storage_root}/<case_name>/${uuid0}/...`, so every run writes under its own prefix.
- Storage commands: `shell: ${storage_cli} cp|rm|mkdir|cat|ls ...` (ossutil-style arguments; `ls` lists a prefix recursively, one object URI per line).
- Catalogs whose files live in the object store (Iceberg, Delta Lake, Paimon, Hudi, unified, Hive): `function: create_catalog("<name>_${uuid0}", {"type": "...", ...})`, not a plain `create external catalog`. A plain `create external catalog` is only for catalogs that need no object-store credentials, such as JDBC/MySQL. Pass the properties you would have written in `PROPERTIES (...)` minus credentials; the helper appends `${storage_props}`. Pass credential keys (`aws.*`, `fs.oss.*`) only for a catalog that must not use the test backend's, e.g. Glue with its own credential chain.
- Databases in a Hive catalog: `function: create_hive_database("<db>_${uuid0}")`, not a plain `create database`, whose data goes to the metastore's default warehouse instead of the test backend. The helper sets a location under `${storage_root}`, and tearDown removes it. Do not write the location in the case: the PR pipeline has no object store and skips every case that names `${storage_root}`. For an Iceberg catalog on a Hive metastore, `create_catalog` sets a default warehouse under `${storage_root}/sqltest_warehouse/`, and tearDown removes it.
- Inline property lists such as `files(...)`: append `${storage_props}`, e.g. `files("path" = "${storage_root}/...", "format" = "parquet", ${storage_props})`.

Minimal Iceberg case:

```sql
-- name: test_iceberg_my_feature
function: create_catalog("ice_cat_${uuid0}", {"type": "iceberg", "iceberg.catalog.type": "hive", "iceberg.catalog.hive.metastore.uris": "${iceberg_catalog_hive_metastore_uris}"})
create database ice_cat_${uuid0}.ice_db_${uuid0} properties ("location" = "${storage_root}/test_iceberg_my_feature/${uuid0}/ice_db_${uuid0}");
set catalog ice_cat_${uuid0};
use ice_db_${uuid0};
create table t1_${uuid0} (c1 int, c2 string);
insert into t1_${uuid0} values (1, 'a'), (2, 'b');
select * from t1_${uuid0} order by c1;

CLEANUP {
drop table if exists ice_cat_${uuid0}.ice_db_${uuid0}.t1_${uuid0} force;
drop database if exists ice_cat_${uuid0}.ice_db_${uuid0} force;
set catalog default_catalog;
drop catalog if exists ice_cat_${uuid0};
shell: ${storage_cli} rm -rf ${storage_root}/test_iceberg_my_feature/${uuid0}/ > /dev/null
} END CLEANUP
```

Backend selection and `bin/storage-cli`: `test/README.md`, "Object storage backend".

### Shared External Services (MUST)

The services in the `[env]` section of `sr.conf` (MySQL, Hive metastore, Kafka and so on) are shared: the CI jobs of all pull requests and branches use the same ones at the same time, while each job has a StarRocks cluster of its own.

- MUST put `${uuid0}`, or another id that is new in every run, in the name of whatever a case creates there: database, table, topic. This includes names inside a `shell: mysql ...` command.
- MUST NOT create, change or drop anything there under a fixed name. Reading preloaded data under its fixed name is fine.
- `drop database if exists <fixed name>` at the start of a case does not make a fixed name safe. It is what deletes the tables of another job that runs the same case at that moment, which then fails with `Unknown database`, `Unknown table` or `doesn't exist` right after it created them. `@sequential` does not help either: it orders the cases of one job.
- A plan that prints the name is no reason for a fixed one. Check the lines that matter with `function: assert_explain_contains(...)`; the tester replaces `${uuid0}` in its arguments too.
- End the `shell:` command that creates the database with the `create database` statement, and create the tables in the next one. The tester takes the last word of that line for the database name and stops with `Duplicate DBs` when two cases end it alike.

```sql
-- name: test_jdbc_my_feature
shell: mysql -h${external_mysql_ip} -P${external_mysql_port} -u${external_mysql_user} -p${external_mysql_password} -e 'create database db_my_feature_${uuid0};'
shell: mysql -h${external_mysql_ip} -P${external_mysql_port} -u${external_mysql_user} -p${external_mysql_password} -e 'create table db_my_feature_${uuid0}.orders (id int);'
create external catalog jdbc_cat_${uuid0} properties ("type"="jdbc", "user"="${external_mysql_user}", "password"="${external_mysql_password}", "jdbc_uri"="jdbc:mysql://${external_mysql_ip}:${external_mysql_port}", "driver_url"="${udf_url}/starrocks-jdbc%2Fmysql-connector-java-5.1.37.jar", "driver_class"="com.mysql.jdbc.Driver");
function: assert_explain_contains("select id from jdbc_cat_${uuid0}.db_my_feature_${uuid0}.orders where id > 1", "`id` > 1")

CLEANUP {
drop catalog if exists jdbc_cat_${uuid0};
shell: mysql -h${external_mysql_ip} -P${external_mysql_port} -u${external_mysql_user} -p${external_mysql_password} -e 'drop database if exists db_my_feature_${uuid0};'
} END CLEANUP
```

### Cluster Mode Tags

```sql
-- Run only in shared-nothing mode
-- name: test_native @native

-- Run only in shared-data mode
-- name: test_cloud @cloud
```

## Writing New Tests

1. **Create T file** in appropriate directory:
   ```
   test/sql/test_feature/T/test_my_feature
   ```
   Name the file without an extension (no `.sql`). The R file has exactly the same name under `R/`; the runner pairs T and R by path and loads every file in those directories whatever its name.

2. **Write test cases**:
   ```sql
   -- name: test_my_feature_basic
   create database test_db_${uuid0};
   use test_db_${uuid0};
   -- Your test SQL here

   CLEANUP {
   drop database if exists default_catalog.test_db_${uuid0} force;
   } END CLEANUP
   ```

3. **Generate R file**:
   ```bash
   python3 run.py -d sql/test_feature/T/test_my_feature -r
   ```

4. **Verify**:
   ```bash
   python3 run.py -d sql/test_feature/R/test_my_feature -v
   ```

## Common Parameters

| Parameter | Description |
|-----------|-------------|
| `-v` | Validate mode (check results) |
| `-r` | Record mode (generate results) |
| `-d PATH` | Specify test path |
| `-c N` | Concurrency (default: 8) |
| `-t N` | Timeout in seconds (default: 600) |
| `-l` | List tests only |
| `--file_filter REGEX` | Filter files by name |
| `--case_filter REGEX` | Filter cases by name |

## Best Practices

1. **Use unique names**: Always use `${uuid0}` for database/table names, above all in a service that other CI jobs share (see "Shared External Services")
2. **Clean up in CLEANUP**: The final drops and storage removal go in the `CLEANUP` block, not at the end of the case body (see "Cleanup")
3. **No hard-coded storage**: Use `${storage_root}`, `${storage_cli}`, `create_catalog` and `${storage_props}`; never `oss://`, `ossutil64` or credentials (see "External Storage and Catalogs")
4. **Order results**: Use `[ORDER]` tag when order matters
5. **Minimal tests**: Test one thing per case
6. **Descriptive names**: Name cases clearly

## Troubleshooting

### Test Fails with Diff

Check the actual vs expected output in the test log.

### Connection Failed

Verify `test/conf/sr.conf` has correct cluster info.

### Timeout

Increase timeout with `-t` parameter.

## Reference

Full documentation: `test/README.md`
