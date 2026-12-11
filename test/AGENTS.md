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
drop database test_db_${uuid0};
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
drop database test_db_${uuid0};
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

<<<<<<< HEAD
=======
### Reads on Another FE

```sql
-- name: test_write_visible_on_other_fe @multi_fe
-- setup statements here, then once:
other_fe: sync;
insert into hive_cat_${uuid0}.db_${uuid0}.t values (1, 1);
other_fe: select count(*) from hive_cat_${uuid0}.db_${uuid0}.t;
```

`other_fe:` runs a statement on another FE, never the leader, and keeps its reads there (`follower_query_forward_mode` is `follower`; do not set it in an `other_fe:` statement). Tag the case `@multi_fe` (reading the file fails if the tag and `other_fe:` do not come together); sync once after the setup, never before the reads that check a change. On a one-FE cluster the statements run on the case's own FE: the case is checked, nothing across FEs is. Details: `test/README.md`, "RUN A STATEMENT ON ANOTHER FE".

#### When a Case Needs Another FE

Every FE keeps its own copy of the metadata and its own caches, and a non-leader FE runs some statements differently from the leader. A one-FE cluster hides bugs in both. Ask two questions about the change under test:

1. **Does a non-leader FE handle the statement differently?** A non-leader forwards DDL, DML, transaction statements and some `SHOW`s to the leader; `RedirectStatus` (`fe-core/.../qe/RedirectStatus.java`) decides which, and `LeaderOpExecutor` sends the statement with the session's catalog, database, user and session variables. If the change adds a statement, changes its `RedirectStatus`, changes what the forward carries, or adds a check or a side effect that runs only on the leader, check the statement through `other_fe:`.
2. **Does the change keep state that the other FEs must see?** Two kinds:
   - Metadata written to the journal (`EditLog`) and replayed on each FE: catalogs, databases, tables, partitions, MVs, users, roles and privileges, resource groups, global variables, storage volumes. Check that the replay builds the same state: write on the leader, read through `other_fe:`.
   - Caches that are not in the journal: external-table metadata (`CachingHiveMetastore`, `CachingIcebergCatalog`, `ConnectorMetadataCache`), statistics (`CachedStatisticStorage`), and any new in-memory cache. Check that a write or `REFRESH` on one FE invalidates the cache on the others.

If either answer is yes, add a `@multi_fe` case for the cross-FE part. If both are no, as for most changes, a one-FE case is enough: planner rules, expressions and functions, BE execution and storage formats return the same result on every FE.

Keep the one-FE checks in ordinary cases even when you add a `@multi_fe` case. The PR pipeline deploys a second FE only for a PR labeled `multi-fe`; without the label `@multi_fe` cases run on one FE and check nothing across FEs.

>>>>>>> 24d103b ([Tool] SQL-tester: keep other_fe: reads on the other FE, run them on a one-FE cluster (#86684))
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

2. **Write test cases**:
   ```sql
   -- name: test_my_feature_basic
   create database test_db_${uuid0};
   use test_db_${uuid0};
   -- Your test SQL here
   drop database test_db_${uuid0};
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

1. **Use unique names**: Always use `${uuid0}` for database/table names
2. **Clean up**: Drop created objects at the end
3. **Order results**: Use `[ORDER]` tag when order matters
4. **Minimal tests**: Test one thing per case
5. **Descriptive names**: Name cases clearly

## Troubleshooting

### Test Fails with Diff

Check the actual vs expected output in the test log.

### Connection Failed

Verify `test/conf/sr.conf` has correct cluster info.

### Timeout

Increase timeout with `-t` parameter.

## Reference

Full documentation: `test/README.md`
