# SQL-tester
This is an introduction for the SQL-tester project.  

## About
SQL-tester is a SQL testing framework for StarRocks , designed to reduce the cost of test case construction. It uses SQL language to write test cases and has the ability to verify test results.

### [**QuickStart**](#quickstart)
Documentation on getting started, installation and simple use.  

### [**Run Parameters**](#run-parameters)
Detailed description of the execution parameters.  

### [**Grammar**](#Grammar)  
Reference documentation for the syntax format and other functions.


# QuickStart
## Prerequisites
### 1. Python

<table>
  <tr>
    <td>Python</td>
    <td>>= 3.8</td>
  </tr>
</table>

### 2. Pip
```shell
yum -y install python-pip
python3 -m pip install --upgrade pip
```

### 3. Requirements
Information about the dependencies is stored in the `requirements.txt`.   
You can install them by:  
```shell
$ python3 -m pip install -r requirements.txt
```

### 4. Config
First you need to prepare a target sr to be tested, and then store their information in `conf/sr.conf`.  
* The mysql-client section stores the basic information about the database connection.
* The replace section holds the variable arguments, you can freely add and use them in shell syntax as `${param}` (we will talk about them later).

- DEMO:  
```yaml
[mysql-client]
host = 172.26.195.96
port = 9032
user = root
password = 
http_port = 8034

[replace]
url = http://${mysql-client:host}:${mysql-client:http_port}
```

#### Object storage backend

Cases that need an object store use three template variables instead of
hard-coding OSS:

* `${storage_root}` - `oss://<bucket>`, `s3://<bucket>` or `file://<path>`
* `${storage_cli}` - `bin/storage-cli` (on OSS it delegates to `ossutil64`)
* `${storage_props}` - comma-separated `"aws.s3.*" = "..."` properties for an
  inline SQL property list such as `files(...)`; `create_catalog` appends the
  same fragment in Python. It is always non-empty; for `local` it is the inert
  `"aws.s3.use_instance_profile" = "false"`. If it is embedded in a `function:`
  argument, write the Python string with single quotes and the SQL with double
  quotes.

All catalogs are created through `create_catalog(name, properties)`, which
takes the same properties a case would have written in `PROPERTIES (...)`
and appends `${storage_props}` unless the case passes its own credentials
(any `aws.*` or `fs.oss.*` key). A catalog that must not get the test
backend's credentials, such as one using Glue's own credential chain, simply
passes the properties it needs:

```sql
function: create_catalog("iceberg_cat_${uuid0}", {"type": "iceberg", "iceberg.catalog.type": "hadoop", "iceberg.catalog.warehouse": "${storage_root}/db/warehouse/"})
```

For an Iceberg catalog on a Hive metastore (`iceberg.catalog.type = hive`) it
also sets `"warehouse" = "${storage_root}/sqltest_warehouse/<catalog name>"`,
unless the case passes a warehouse or its own credentials, or `[env.oss]` is not
configured (the PR pipeline). A database created
without a `location` then lands on the test backend, and tearDown removes the
whole warehouse after CLEANUP. A Hive catalog has no such
property, so create its databases with a helper that sets a `location` there:

```sql
function: create_hive_database("hive_cat_${uuid0}.db_${uuid0}")
```

Without a configured backend both helpers leave the data in the metastore's own
default warehouse, so the case still runs. A case that names `${storage_root}`
itself is skipped there.

Select the backend under `[replace]` and keep the credentials in `[env.oss]`:

```ini
[replace]
object_store_type = minio   # oss | s3 | minio | local
#object_store_root = s3://my-bucket/prefix

[env.oss]                   # S3-compatible credential block
oss_bucket = my-bucket
oss_ak = minioadmin
oss_sk = minioadmin
oss_region = us-east-1
oss_endpoint = http://127.0.0.1:9000
```

`bin/storage-cli` implements the ossutil-style `cp/rm/mkdir/cat/ls` commands on top
of `aws s3` (preferred) or `mc`, so the test statements work unchanged against
MinIO or S3. CI keeps `object_store_type = oss`; the shim delegates to the real
`ossutil64`. `mkdir` is best-effort: it creates the bucket/prefix and always
returns 0, so a case can just write `mkdir <path> > /dev/null` without checking
the exit code. Upload and `rm` output is silenced by the shim.

Cases that exercise object-store-only behavior (a `:` in a path component,
presigned URLs, or the storage-volume/auth properties themselves) stay OSS-only;
they are not converted and are not expected to run against local/MinIO.

For a plain directory (no object store at all), use `object_store_type = local`
and point `object_store_root` at a path the test runner, FE and BE can all see
at the same absolute path:

```ini
[replace]
object_store_type = local
object_store_root = file:///tmp/starrocks-sql-test/storage
# object_store_root is optional; the default is the path above

[env.oss]
# left empty: local does not use credentials
```

Cases then use `file://...` paths, and `bin/storage-cli` maps the commands to
`cp` / `rm` / `mkdir` / `cat`. A local copy creates the destination parent
first, because unlike S3 a filesystem does not create the prefix implicitly.

### 5. Test Data
To use the data `${DATA}` like ssb/tpcds/tpch, you need to download them to the dir: `common/data/[ssb|tpch|tpcds]`. Then you can load them in case like: `function: prepare_data("${DATA}", "${db[0]}")`

## Running your test
```shell
# run concurrent cases
$ python3 run.py 
# run sequential cases
$ python3 run.py -a sequential -c 1 -v
```

# Run Parameters

This describes the parameters for running the test cases.


## USAGE

```shell
$ python3 run.py [-d|--dir=] [-v] [-r] [-p] [-l] [-c|--concurrency=] [-t|--timeout=] [-a|--attr=] [--file_filter=] [--case_filter=]
```

## Introduction

**`-d|--dir=` [Optional]**  
We use it to specify the path where the target use case to be run is stored. The default value is `./sql`. You can run all the use cases without specifying it. The value supports both directory and use case paths.

**`-r|--record` | `-v|--validate` [Optional. Default: -v]**  
There are two types of test files in SQL-tester:  
- T  
File stores the SQL statements of the cases.
- R  
File stores the SQL statements and the execution results that need to be verified of the use cases.  

Accordingly, there are two modes of operation.  
- RECORD MODE`[-r|--record]`  
Cases in the files of type T will be executed and the results will be saved to the corresponding R file in order to use them in VALIDATE MODE in the future.
- VALIDATE MODE`[-v|--validate]  
Cases in the files of type R will be executed, the framework will compare the actual results with the expected results in the file. If they do not match, the case is fail.

**`-p|--part` [Optional]**  
It works only in record mode. If you add this parameter, the step of saving the test results, only the information of the executed cases will be updated, and the other cases in the file will not be affected. Otherwise, all the file contents will be overwritten.

**`-c|--concurrency=` [Optional. Default: 8]**  
Number of concurrent use cases to run, default is 8.

**`-t|--timeout=` [Optional. Default: 600]**  
The execution timeout(s) for a single case, default is 10 min. Once the case's running time exceeds the threshold, it will fail and exit.

**`-l|--list` [Optional]**  
With this parameter, the framework will just list the names of the cases that need to be executed, but will not actually execute them.

**`-a|--attr` [Optional]**  
tag filters, format: tag1,tag2...

**`--file_filter=` [Optional]**  
The format of the values is a regular expression, and only test cases in files with filenames that match it will be executed.   
If you're not sure of the scope of impact, you can list them first with `-l` firstly.

**`--case_filter=` [Optional]**  
The format of the value is a regular expression, and only test cases whose names match it will be executed.

**`--skip_reruns` [Optional]**
By default, all cases will run 3 times and passed 3 times, if this parameter provided, all case will be run exactly only once, default False.

**`--random-settings=SEED|auto` [Optional. Validate mode only]**
Runs every case with random, result-invariant session variables -- `pipeline_dop`, `chunk_size`, spilling, query cache, runtime filters, aggregation stages, join reorder and other optimizer switches -- so the same cases also cover the execution paths behind them. The variables, their defaults and the values to try are in `lib/random_settings.json` (see [KEEP THE DEFAULT SESSION VARIABLES](#13-keep-the-default-session-variables)). Each variable of a case takes its value from the seed, the case name and the variable name: the run prints the seed, each case prints its settings and a replay command, and `--random-settings=SEED --case_filter='^case_name$'` gives the case the same settings again. Because every variable draws on its own, adding or changing one variable in the JSON leaves the others as they were, so runs with the same seed stay comparable across commits. `auto` picks a new seed.
A case keeps the default settings when its output shows them: EXPLAIN, TRACE, profiles, `@@` variables, and the `function:` checks that read a plan, such as `print_hit_materialized_view` and `assert_explain_contains`. Tag any other case whose result depends on the settings with `@no_random_settings` (see [KEEP THE DEFAULT SESSION VARIABLES](#13-keep-the-default-session-variables)).

# Grammar
This describes the grammar of SQL-tester framework, and how to add your cases.

## Add Cases

### 1. Path
Default: `./sql`  

### 2. Content of case files
You can store multiple test cases in a single case file. They will be saved in the T or R directories by default.
### 2.1. T
It is used to store all the execution statements of the test case, and you can list them in an orderly manner.  If you don't want to write the R file manually, you can run the use case through `python3 run.py -d ${T} -r` and generate the corresponding R file
The first line contains the name of the test case in the format: `-- name: ${case name}`. Name format: `[a-zA-Z0-9_-]+`  
Starting from the second line, it lists all the test statements to be executed, such as `create, select, drop`...  

- Format:
```sql
-- name: ${case name}
SQL1;
SQL2;
SQL3;
```

- Example:
```sql
-- name: test_alter_array_partition
show backends;
select connection_id();
create database test_array_ee2a58b4_64a9_11ed_9ab7_00163e0b9de0;
use test_array_ee2a58b4_64a9_11ed_9ab7_00163e0b9de0;
create table t0(c0 INT, c1 array<int>)duplicate key(c0) partition by range(`c0`)(PARTITION `p100` VALUES LESS THAN ('100'),PARTITION `p1000` VALUES LESS THAN ('1000'),PARTITION `p10000` VALUES LESS THAN ('10000'))distributed by hash(c0) buckets 1 properties('replication_num'='1');
insert into t0 values(99, [1,2,3]),(999, [4,5,6]),(9999, [7,8,9]);
alter table t0 RENAME PARTITION p100 p99;
select * from t0 order by c0;
drop database test_array_ee2a58b4_64a9_11ed_9ab7_00163e0b9de0;
```

### 2.2. R
In addition to the test statements, the R file will also hold information about the results to be verified.  
The first line is the same with T.  
Starting from the second line, in addition to listing the SQL to be executed, if you also want to check the result of his execution, you need to follow the result information immediately after the test statement and wrap them with `-- result: ` and `-- !result`.
- Format:
```sql
-- name: ${case name}
SQL1;
-- result: 
RES LINE1
RES LINE2
-- !result
SQL2;
```

- Example:
```sql
-- name: test_alter_array_partition
show backends;
select connection_id();
create database test_array_ee2a58b4_64a9_11ed_9ab7_00163e0b9de0;
use test_array_ee2a58b4_64a9_11ed_9ab7_00163e0b9de0;
create table t0(c0 INT, c1 array<int>)duplicate key(c0) partition by range(`c0`)(PARTITION `p100` VALUES LESS THAN ('100'),PARTITION `p1000` VALUES LESS THAN ('1000'),PARTITION `p10000` VALUES LESS THAN ('10000'))distributed by hash(c0) buckets 1 properties('replication_num'='1');
insert into t0 values(99, [1,2,3]),(999, [4,5,6]),(9999, [7,8,9]);
alter table t0 RENAME PARTITION p100 p99;
select * from t0 order by c0;
-- result: 
99	[1,2,3]
999	[4,5,6]
9999	[7,8,9]
-- !result
drop database test_array_ee2a58b4_64a9_11ed_9ab7_00163e0b9de0;
```

## Feature
### 1. Skip Check
It shows ways to skip result checking in record mode.
#### 1.1 SKIP ARRAY
`skip_res_cmd` array in `lib/skip.py` holds all the statement expressions that need to be filtered and checked.  
For all use cases, if the execution finds that the SQL satisfies any of the regular expressions, the framework will skip the check round.
- Example:
```python
skip_res_cmd = [
    "${SKIP_SQL_REG_1}",
    "${SKIP_SQL_REG_2}"
]
```

#### 1.2 SKIP FLAG
You can skip the check round by adding the **`[UC]`** flag in front of the statement that needs to skip the check.  
Compared to `SKIP ARRAY`, `[UC]` is more flexible as it affects a single case without affecting other cases.
```sql
-- name: ${case name}
[UC]SQL1;
-- result: 
RES LINE1
RES LINE2
-- !result
SQL2;
```

### 2. SHELL
The test framework supports shell commands, you just need to add **`shell: `** in front of the command. Also, the framework supports the use of variables in commands to some extent. Some variables are naturally supported, such as root_path and so on. Of course, you can set custom variables in the `replace` section of `conf/sr.conf` and use it in the format of "${variable name}".  
The shell statement will not check the return result by default, and the use case will fail as soon as it is executed with an error.When the result is set, both return code / stdout(stderr) will be checked.  
- format:
```sql
shell: ***
-- result: 
returncode
stdout/stderror
-- !result
```

- Example (ADD VARIABLE):
```yaml
# conf/sr.conf
[replace]
VAR_1 = ABCDEFG
```

- Example (USE VARIABLE):
```sql
-- name: ${case name}
SQL1;
shell: shell_command
SQL2;
```

- Example (NORMAL):
```sql
-- name: ${case name}
SQL1;
shell: echo ${VAR_1}
SQL2;
```

- Example (JSON CHECK):
```sql
-- name: ${case name}
SQL1;
shell: curl *****
-- result: 
0
{
    "check_field_1": "value1",
    "check_field_2": "value2"
}
-- !result
SQL2;
```

### 3. FUNCTION
The test framework supports python functions. You can define your functions in the `StarrocksSQLApiLib` class in `lib/sr_sql_lib.py` such as `wait_load_finish`. The use case will continue to run only after the function execution is finished.  
Of course, you can add assertions to the function to guarantee correctness.   
For example, you can wait for the task to finish in the function.

- Example(DEFINE FUNCTION):
```python
def func_1(self, param1, param2):
    # assert statements
    pass
```

- Example(USE FUNCTION):
```sql
- name: ${case name}
SQL1;
function: func_1("var1", "var2")
SQL2;
```

### 4. CHECK IN ORDERLY MANNER
The multi-row check of SQL execution result is unordered by default, but for some statements like order by, we need to guarantee the correct order of result.  
You can check them by prefixing the SQL statements with `[ORDER]` tags.
```sql
-- name: ${case name}
[ORDER]SQL1;
-- result: 
RES LINE1
RES LINE2
-- !result
SQL2;
```

`[UNORDERED]` is the opposite tag, and says the row order of a multi-row result is not part of
what the case asserts. It matches the current default, so adding it changes nothing about how a
case runs today; what it does is let a case say so, instead of leaving it to be inferred from the
absence of `[ORDER]`. Prefer writing one of the two whenever a statement can answer with more
than one row -- a plain statement with no tag cannot be told apart from one nobody thought about.

`[UNORDERED]` also makes recording (`-r`) reproducible: its rows are written to the R file sorted,
so re-recording a statement whose row order is not fixed no longer produces a diff that says
nothing. Rows of untagged statements are recorded in the order the server returned them, as
before. Checking is unaffected either way -- an unordered result is compared as a multiset, so a
sorted R file and an unsorted answer still match.

```sql
-- name: ${case name}
[UNORDERED]select * from t;
-- result: 
RES LINE1
RES LINE2
-- !result
```

Neither tag reaches a `function:` line. A function's result is compared as one string, so its row
order is always part of the assertion and the order has to come from the query itself -- with a
tiebreak, if the sort key can repeat.


### 5. REGULAR CHECKS FOR SQL RESULTS
Some SQL execution results have variables (such as ID).In addition to using SKIP CHECK and UNCHECK, the framework supports regular checks.  
Note: Before using, please make sure the SQL is not in the SKIP CHECK list.

Usage: Add the [REGEX] marker before the result to be verified.
```sql
-- name: ${case name}
SQL1;
-- result: 
[REGEX]***
-- !result
```
- Example:
```sql
-- name: test_sql_regex
create table t0 ( c0 int ) distributed by hash(c0) buckets 2 properties("replication_num" = "3");
insert into t0 values (1), (1), (2), (3);
select * from t0 order by c0;
-- result:
[REGEX]1\n1\n2\n3
-- !result
explain select 1;
-- result:
[REGEX].*PARTITION: UNPARTITIONED.*
-- !result
```


### 6. SPECIFY THE CLUSTER MODE TO RUN
By default, the cases will run in both cloud&native mode. If you expect to run it only in a certain mode, you can specify it by the case tag.  
Usage: Add the `@native`(shared_nothing deployment) or `@cloud`(shared_data deployment) tag in case name lines.  
```sql
-- name: ${case name} @cloud
...

-- name: ${case name} @native
...
```

### 7. EXECUTE QUERIES ON OTHER SQL ENGINES
All sqls are executed by the StarRocks cluster by default. Besides, you can also execute queries on other SQL engines. As of now, we support hive, spark, and trino. 

Usage: 
```sql
SELECT 1, 2; -- executed by StarRocks

trino: SELECT 1, 2; -- executed by trino

spark: SELECT 1, 2; -- executed by spark

hive: SELECT 1, 2; -- executed by hive
```
### 8. LOOP
Loop through the statements within the structure until all results are as expected.  
Any usage of wait function written in lib will be deprecated!  

The structure consists of three parts:
- PROPERTY: Optional. Can only be the first line of the structure.
  - timeout : Loop timeout(s), default 60. If the timeout is reached, the case will exit with False.
  - interval: The interval(s) between rounds, default 10.
  - desc    : Description
- STATEMENT:
  - Executable commands, including SQL/functions/shells...
  - Multiple statements are allowed
  - The results of the statements are all expected to be True and do not need to be recorded in result flag.
  - If you need to further verify the result, you can store it in a variable by `k=statement`, and then verify it through the check method.
- CHECK:
  - Format: `CHECK: ${assert statement}`
  - Multiple checks are allowed
  - Until all checks in the structure pass, exit the loop and return True
  - For preorder results, the framework provides some common functions to facilitate writing assertions.
    - to_json
    - to_array
    - ...
    - Please contact us if you have any needs.
    
Usage: 
```sql
LOOP {
  PROPERTY: {"timeout": ${timeout(s)}, "interval": ${interval}, "desc": "${description}"}
  stat1
  stat2
  CHECK1
  stat3
  CHECK2
  ...
} END LOOP
```

- Example:
```sql
...
 
LOOP {
  PROPERTY: {"timeout": 120, "interval": 10, "desc": "wait alter table finish"}
  result=SHOW ALTER MATERIALIZED VIEW;
  CHECK: to_array(${result})[-1][8] == "FINISHED"
} END LOOP

```

### 9. Concurrency
To satisfy the need for concurrent statement execution, a concurrency construct, consisting of multiple threads.  
Each thread is a relatively independent part that inherits public variables from the execution state of the case and is also allowed to share variables privately within the thread.  
Three ways to exit the structure:
- Any statement in any thread fails to execute or fails an assertion.
- All threads are executed successfully and the checksum is successful
- Case times out

Usage: 
```sql
CONCURRENCY {
  -- thread name 1:
    statement 1
    -- result:
    ${result of statement 1}
    -- !result
    statement 2;
    -- result:
    ${result of statement 2}
    -- !result
    ...

  -- thread name 2:
    statement 3
    -- result:
    ${result of statement 3}
    -- !result

} END CONCURRENCY
```

- Example:
```sql
...
 
res=select 4;
-- result:
4
-- !result

CONCURRENCY {
  -- thread 1:
    shell: curl ${stream_load_cmd}
    -- result:
    0
    {
        "Status": "Success",
        "Message": "OK"
    }
    -- !result
    res=select 3;
    -- result:
    3
    -- !result
    
    shell: echo ${res}
    -- result:
    0
    3
    -- !result
    

  -- thread 2:
    
    shell: echo ${res}
    -- result:
    0
    4
    -- !result

} END CONCURRENCY
```

### 10. CLEANUP

Custom cleanup statements that run in tearDown for each case, regardless of pass/fail. This is useful for deleting objects (tables/databases/catalogs) or removing external side-effects.

* Usage:

```sql
-- name: ${case name}
...

CLEANUP {
  -- SQL statements must end with ';'
  DROP TABLE IF EXISTS default_catalog.db_${uuid0}.t1 FORCE;
  DROP DATABASE IF EXISTS default_catalog.db_${uuid0} FORCE;

  -- You can also run shell or function statements
  shell: echo "cleanup ${uuid0}"
  function: your_python_helper("arg1")
} END CLEANUP
```

* Notes:
* The framework's built-in cleanup (dropping parsed DATABASE/RESOURCE) still runs; CLEANUP is an addition for fine-grained or external cleanup.
* Results in CLEANUP are not validated; failures will be logged but do not block other cleanup steps.

### 11. SET_VAR

Run a block of SQL statements repeatedly under different session variable combinations. This is useful for verifying that queries produce consistent results regardless of optimizer/runtime settings such as late materialization, runtime filter, etc.

* Usage:

```sql
-- name: test_with_session_vars
create database test_db_${uuid0};
use test_db_${uuid0};
create table t1 (c1 int, c2 string) DUPLICATE KEY(c1) DISTRIBUTED BY HASH(c1) PROPERTIES('replication_num' = '1');
insert into t1 values (1, 'a'), (2, 'b'), (3, 'c');

SET_VAR {
  PROPERTY: [{"enable_late_materialization": "true"}, {"enable_late_materialization": "false"}]
  select * from t1 order by c1;
  select count(*) from t1;
} END SET_VAR

drop database test_db_${uuid0};
```

* `PROPERTY` must be a JSON array of objects. Each object is a set of `{variable_name: value}` pairs representing one session variable combination.
* You can specify multiple variables per combination:

```sql
SET_VAR {
  PROPERTY: [{"enable_late_materialization": "true", "new_planner_optimize_timeout": "10000"}, {"enable_late_materialization": "false", "new_planner_optimize_timeout": "10000"}]
  select c1, c3 from t2 where c2 > 10 order by c1;
} END SET_VAR
```

* In **record mode** (`-r`), the framework executes the block with the first variable combination and records the results. Subsequent combinations are also executed to verify they succeed.
* In **validate mode** (`-v`), the framework executes the block once per combination and checks every run against the same expected results from the R file.
* The `[UC]` (uncheck), `[ORDER]`, `[UNORDERED]`, and `[REGEX]` flags are supported on individual statements inside the block.
* `SET_VAR` blocks must NOT be nested inside `LOOP` blocks.

### 12. RUN A STATEMENT ON AN OBSERVER FE

A statement prefixed with `observer:` runs on an observer FE of the cluster instead of the FE in `[cluster]`. Use it to check that a change made through one FE is visible through the others, e.g. that a write to an external table invalidates the table's cache on every FE.

```sql
-- name: test_hive_write_visible_on_other_fe @multi_fe
create external catalog hive_cat_${uuid0} properties ("type"="hive", "hive.metastore.uris"="${hive_metastore_uris}");
create database hive_cat_${uuid0}.db_${uuid0};
create table hive_cat_${uuid0}.db_${uuid0}.t (k int, v int);
-- once, after the setup: let the other FE replay the catalog from the journal
observer: sync;

insert into hive_cat_${uuid0}.db_${uuid0}.t values (1, 1);
-- right after the write, no sync: the write must be visible when it returns
observer: select count(*) from hive_cat_${uuid0}.db_${uuid0}.t;
observer: [ORDER]select k, v from hive_cat_${uuid0}.db_${uuid0}.t order by k;
```

* The R file records an `observer:` statement like any SQL statement: the statement, then its `-- result:` block. `[UC]` goes before the prefix, `[ORDER]` / `[UNORDERED]` after it, `[REGEX]` and `E:` results work as usual.
* The FE is an alive observer from `SHOW FRONTENDS` other than the one in `[cluster]`. A follower is not picked: it replays the journal and caches metadata the way an observer does. Point `[cluster]` at the leader: a case that runs on the cluster's only observer fails. Once connected, the framework looks the connection up in `SHOW PROCESSLIST` to see which FE it landed on, and fails the case if that is not an observer or is the case's own FE, so a wrong pick cannot pass by reading on the leader. The connection is opened once per case, follows the case's current catalog and database (looked up again only after the case runs `USE` or `SET CATALOG`, so a read follows the statement before it without a round trip in between), and starts with the same default session variables as the case's own connection. Session variables a case `SET`s are not copied; write `observer: set ...;` if the other FE needs them.
* The connection sets `follower_query_forward_mode` to `follower`, so the other FE runs its reads itself. Otherwise a non-leader forwards a query to the leader when the variable is `leader` (it can be set globally) or when its replay lags behind, and the read passes without running on the FE it is meant for. Reading a file fails if an `observer:` statement sets the variable, with `SET` or a `SET_VAR` hint. A query inside an explicit transaction (`observer: begin;`) still runs on the leader: a non-leader forwards every query of a transaction.
* `observer:` does not run `SYNC`. Metadata kept in the journal (catalogs, internal tables) reaches a non-leader FE asynchronously, by design; write `observer: sync;` once after the setup. Do not sync before the reads that check a change: that waits out exactly the delay the case is meant to catch.
* With no observer to reach, `observer:` statements run on the case's own FE, over a connection of their own: a cluster with one FE, one with a leader and followers only, or one whose observers share the case FE's IP (`SHOW FRONTENDS` gives them its address). The case and its R file are still checked, nothing across FEs is, and the log says so (`[OBSERVER] none: ...`). A statement that acts on the FE it runs on, e.g. `ADMIN SET FRONTEND CONFIG`, then acts on the case's own FE. A cluster whose observers are all down fails the case, and so does one whose `SHOW FRONTENDS` does not list the FE the case's connection is on: the observer could be the case's own FE.
* `observer:` sends its statement as text. For a prepared statement over the binary protocol, call `function: connect_prepared_to_observer()` once. After that, `execute_prepared_sql()` and the other functions of the prepared connection run on the observer, or on the case's own FE when there is none. A case can also check what the observer does with a change that it has already replayed, for example whether it still uses a cached plan. Such a case runs `observer: sync;` before the read, because until then the old rows are right.
* Tag such cases `@multi_fe` (`-a multi_fe` runs only them). Reading a file fails if a case runs `observer:` without the tag, or carries the tag without an `observer:` statement.
* `other_fe:` is the old name of the prefix and no longer runs: a case that still has it fails, and the message says to rename it. Rename it in both the T and the R file. Recording (`-r`) stops before it runs anything if a T file it reads still has the old name.
* Put several write-then-read pairs in a case: a stale window can be shorter than the gap between two statements. Do not wrap the reads in `LOOP`, which retries until the stale read goes away. `observer:` is not supported inside `CONCURRENCY`.

### 13. KEEP THE DEFAULT SESSION VARIABLES

`run.py --random-settings` gives each case random, result-invariant session variables. A case whose result depends on them anyway -- it expects a memory-limit error that spilling avoids, or reads row order that `pipeline_dop` changes -- opts out with the `@no_random_settings` tag and runs with the defaults:

```sql
-- name: test_agg_mem_limit_error @no_random_settings
...
```

Cases with EXPLAIN, TRACE, profiles, `@@` variables or plan-reading `function:` checks keep the defaults without the tag.

The variables come from `lib/random_settings.json`. Each entry names a `variable`, its `default` and the other `values` to try as SQL literals; the default and each value are equally likely, and the default is never listed in `values`. `also_set` adds variables SET together with any of the values, `requires` keeps the variable at its default unless another variable ends up at a given value (it has no effect otherwise), and `keep_default_if_calls` keeps it at its default in a case that calls one of the listed `function:` checks. `excluded` records variables left out on purpose and why. A `random_settings.*.json` file next to it adds the variables of another edition. `python3 lib/test_random_settings.py` checks the file.

```json
{"variable": "cbo_max_reorder_node_use_dp", "default": "10", "values": ["0", "4"],
 "requires": {"cbo_enable_dp_join_reorder": "true"}}
```
