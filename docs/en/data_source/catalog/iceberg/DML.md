---
sidebar_position: 60
displayed_sidebar: docs
keywords: ['iceberg', 'dml', 'insert', 'sink data', 'overwrite']
description: "StarRocks Iceberg Catalog supports a variety of Data Manipulation Language (DML) operations, including inserting data into Iceberg tables."
products: [oss, enterprise, cloud, anywhere]
---

# Iceberg DML operations

StarRocks Iceberg Catalog supports a variety of Data Manipulation Language (DML) operations, including inserting data into Iceberg tables.

You must have the appropriate privileges to perform DML operations. For more information about privileges, see [Privileges](../../../administration/user_privs/authorization/privilege_item.md).

## INSERT

Inserts data into an Iceberg table. This feature is supported from v3.1 onwards.

Similar to loading data into StarRocks native tables, if you have the [INSERT privilege](../../../administration/user_privs/authorization/privilege_item.md#table) on an Iceberg table, you can use the [INSERT](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) statement to sink the data to the Iceberg table. Currently, only Parquet-formatted Iceberg tables are supported.

For Parquet data files, StarRocks honors the Iceberg table properties `write.parquet.page-size-bytes`, `write.parquet.dict-size-bytes`, and `write.parquet.row-group-size-bytes`. Each value must be a positive integer no greater than 2,147,483,647 bytes; an invalid value rejects the write. If a property is absent, StarRocks uses its writer default: 1 MiB for data pages and dictionary pages, and 128 MiB for row groups. These properties do not configure position-delete files.

For Parquet data files, set the Iceberg table property `write.parquet.compression-level` to an integer to control the selected codec's compression level. Accepted ranges are -131072 to 22 for ZSTD, -1 to 9 for GZIP, and 0 to 11 for Brotli. Other codecs do not support an explicit level. An invalid value rejects the write. If this property is absent, the Parquet writer uses its codec default. The level does not apply to position-delete files.

For Parquet data files, StarRocks also honors Iceberg per-column compression properties `write.parquet.compression-codec.column.<col>` and `write.parquet.compression-level.column.<col>`. Valid codecs are `zstd`, `brotli`, `lz4`, `gzip`, `snappy`, and `uncompressed`. Columns without an override keep the table codec and level. An invalid codec or level rejects the write. These properties do not apply to position-delete files. If a column overrides the codec but not the level, `write.parquet.compression-level` is applied only when the column codec matches the table codec; otherwise the overriding codec's default level is used. Nested Iceberg names such as `items.element` and `attrs.value` are mapped to the Parquet leaf paths `items.list.element` and `attrs.key_value.value`.

:::caution

From v4.2.1 onwards, StarRocks encodes Iceberg `timestamptz` (`TIMESTAMP WITH TIME ZONE`) data columns and partition transforms in UTC using the session time zone. Because StarRocks represents `timestamptz` as offset-less `DATETIME`, distinct UTC instants in the repeated local hour of a daylight saving time (DST) fall-back transition (for example, `2026-11-01 05:30Z` and `06:30Z` in `America/New_York`) materialize as identical local `DATETIME` values during `INSERT ... SELECT` and are written as the earlier occurrence; set `time_zone = 'UTC'` if exact preservation across DST fall-back transitions is required. When performing a rolling upgrade to a version that includes this behavior, upgrade BE nodes before FE nodes; otherwise an upgraded FE can dispatch the `__iceberg_transform_timestamptz_identity` transform to an older BE and fail writes to `timestamptz`-partitioned Iceberg tables. If existing write jobs manually convert values using `CONVERT_TZ(..., 'UTC')` as a workaround for earlier versions, remove that workaround after upgrading to avoid double timezone conversion.

:::

### Syntax

```SQL
INSERT {INTO | OVERWRITE} <table_name>
[ (column_name [, ...]) ]
{ VALUES ( { expression | DEFAULT } [, ...] ) [, ...] | query }

-- If you want to sink data to specified partitions, use the following syntax:
INSERT {INTO | OVERWRITE} <table_name>
PARTITION (par_col1=<value> [, par_col2=<value>...])
{ VALUES ( { expression | DEFAULT } [, ...] ) [, ...] | query }
```

:::note

`NULL` values are allowed in partition columns. Rows whose partition value is `NULL` are written to the partition whose partition value is `NULL`.

:::

### Parameters

#### INTO

Appends the data to the Iceberg table.

#### OVERWRITE

Overwrites the existing data of the Iceberg table. Only the partitions that receive new data are overwritten, and the other partitions are kept. This behavior does not depend on the `dynamic_overwrite` variable, which has no effect on Iceberg tables. For an unpartitioned table, all existing data is replaced. If the query returns no rows, no data is overwritten, even for an unpartitioned table.

#### column_name

The name of the destination column to which you want to load data. You can specify one or more columns. Multiple columns are separated with commas (`,`).
- You can only specify columns that actually exist in the Iceberg table.
- The destination columns must include the partition columns of the Iceberg table.
- The destination columns are mapped one on one in sequence to the columns in the SELECT statement (source columns), regardless of what the destination column names are.
- If no destination columns are specified, the data is loaded into all columns of the Iceberg table.
- If a non-partition source column cannot be mapped to any destination column, StarRocks writes the default value `NULL` to the destination column.
- If the data types of the source and destination columns mismatch, StarRocks performs an implicit conversion on the mismatched columns. If the conversion fails, a syntax parsing error will be returned.

:::note
You cannot specify the `column_name` property if you have specified the PARTITION clause.
:::

#### expression

Expression that assigns values to the destination column.

#### DEFAULT

Assigns a default value to the destination column.

#### query

Query statement whose result will be loaded into the Iceberg table. It can be any SQL statement supported by StarRocks.

#### PARTITION

The partitions into which you want to load data. You must specify all partition columns of the Iceberg table in this property. The partition columns that you specify in this property can be in a different sequence than the partition columns that you have defined in the table creation statement. If the partition spec of the Iceberg table contains a non-identity transform (for example, `day()` or `bucket()`), the PARTITION clause is not supported.

:::note
You cannot specify the `column_name` property if you have specified the PARTITION clause.
:::

### Examples

1. Insert three data rows into the `partition_tbl_1` table:

   ```SQL
   INSERT INTO partition_tbl_1
   VALUES
       ("buy", 1, "2023-09-01"),
       ("sell", 2, "2023-09-02"),
       ("buy", 3, "2023-09-03");
   ```

2. Insert the result of a SELECT query, which contains simple computations, into the `partition_tbl_1` table:

   ```SQL
   INSERT INTO partition_tbl_1 (id, action, dt) SELECT 1+1, 'buy', '2023-09-03';
   ```

3. Insert the result of a SELECT query, which reads data from the `partition_tbl_1` table, into the same table:

   ```SQL
   INSERT INTO partition_tbl_1 SELECT 'buy', 1, date_add(dt, INTERVAL 2 DAY)
   FROM partition_tbl_1
   WHERE id=1;
   ```

4. Insert the result of a SELECT query into the partitions that meet two conditions, `dt='2023-09-01'` and `id=1`, of the `partition_tbl_2` table:

   ```SQL
   INSERT INTO partition_tbl_2 SELECT 'order', 1, '2023-09-01';
   ```

   Or

   ```SQL
   INSERT INTO partition_tbl_2 partition(dt='2023-09-01',id=1) SELECT 'order';
   ```

5. Overwrite all `action` column values in the partitions that meet two conditions, `dt='2023-09-01'` and `id=1`, of the `partition_tbl_1` table with `close`:

   ```SQL
   INSERT OVERWRITE partition_tbl_1 SELECT 'close', 1, '2023-09-01';
   ```

   Or

   ```SQL
   INSERT OVERWRITE partition_tbl_1 partition(dt='2023-09-01',id=1) SELECT 'close';
   ```

### Parquet data-page version

For Parquet data files, the Iceberg table property `write.parquet.page-version` accepts `v1` or `v2` (case-insensitive). If absent, StarRocks writes DataPage V1. An invalid value rejects the write. DataPage V2 writes are rejected when the data-file schema contains a BOOLEAN column, including one nested in an array, map, or struct, because the StarRocks reader cannot currently decode its RLE-encoded values. This property does not configure position-delete files. Parquet data-page version is separate from Iceberg table format version.

### Parquet dictionary encoding

For Parquet data files, the Iceberg table property `write.parquet.dict-encoding-enabled.column.<col>` accepts `true` or `false` (case-insensitive). If absent, StarRocks uses dictionary encoding (falling back to PLAIN when the dictionary grows too large). An invalid value rejects the write. This property does not configure position-delete files. Nested Iceberg names such as `items.element` are mapped to the Parquet leaf path `items.list.element`.

### Parquet value encoding

For Parquet data files, the StarRocks-specific table property `write.parquet.encoding.column.<col>` selects the non-dictionary value encoding for that column. Allowed values are `PLAIN`, `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, and `BYTE_STREAM_SPLIT` (case-insensitive). Setting this property disables dictionary encoding for that column, because Arrow applies a chosen encoding only when the dictionary is off. An invalid encoding name, or an encoding that is not valid for the column's Parquet physical type, rejects the write. If absent, StarRocks keeps dictionary encoding with PLAIN as the fallback. This property does not configure position-delete files. Other engines ignore this property. Nested Iceberg names such as `items.element` are mapped to the Parquet leaf path `items.list.element`.

### Parquet page row limit

For Parquet data files, the Iceberg table property `write.parquet.page-row-limit` accepts a positive integer. A page closes at this row count or at `write.parquet.page-size-bytes`, whichever comes first. An invalid value rejects the write. If absent, StarRocks keeps the writer default of 20,000 rows. This property does not configure position-delete files.

## DELETE

You can use the DELETE statement to delete data from Iceberg tables based on specified conditions. This feature is supported from v4.1 and later. The `WITH` clause, the `USING` clause, and `FOR VERSION AS OF` are supported from v4.2 and later. The WHERE clause is required, and the PARTITION clause is not supported.

### Syntax

```SQL
[WITH <with_query> [, ...]]
DELETE FROM <table_name> [FOR VERSION AS OF <branch_name>]
[USING <relation> [, ...]]
WHERE <condition>
```

### Parameters

- `table_name`: The name of the Iceberg table you want to delete data from. You can use:
  - Fully qualified name: `catalog_name.database_name.table_name`
  - Database-qualified name (after setting catalog): `database_name.table_name`
  - Table name only (after setting catalog and database): `table_name`

- `branch_name`: The branch to delete rows from. The rows are read from the branch and the change is committed to it. It must be a branch, not a tag.

- `relation`: The tables or sub-queries that `condition` joins the target table with. A target row that matches several of their rows is deleted once.

- `with_query`: Common table expressions that `condition` can reference.

- `condition`: The condition to identify which rows to delete. It can include:
  - Comparison operators: `=`, `!=`, `>`, `<`, `>=`, `<=`, `<>`
  - Logical operators: `AND`, `OR`, `NOT`
  - `IN` and `NOT IN` clauses
  - `BETWEEN` and `LIKE` operators
  - `IS NULL` and `IS NOT NULL`
  - Sub-queries with `IN` or `EXISTS`

### Examples

#### Basic DELETE operations

Delete rows matching a simple condition:

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE id = 3;
```

#### DELETE with IN and NOT IN

Delete multiple rows using IN clause:

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE id IN (18, 20, 22);
DELETE FROM iceberg_catalog.db.table1 WHERE id NOT IN (100, 101, 102);
```

#### DELETE with logical operators

Combine multiple conditions:

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE age > 30 AND salary < 70000;
DELETE FROM iceberg_catalog.db.table1 WHERE status = 'inactive' OR last_login < '2023-01-01';
```

#### DELETE with pattern matching

Use LIKE for pattern-based deletion:

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE name LIKE 'A%';
DELETE FROM iceberg_catalog.db.table1 WHERE email LIKE '%@example.com';
```

#### DELETE with range conditions

Use BETWEEN for range-based deletion:

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE age BETWEEN 30 AND 40;
DELETE FROM iceberg_catalog.db.table1 WHERE created_date BETWEEN '2023-01-01' AND '2023-12-31';
```

#### DELETE with NULL checks

Delete rows with or without NULL values:

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE name IS NULL;
DELETE FROM iceberg_catalog.db.table1 WHERE email IS NULL AND phone IS NULL;
DELETE FROM iceberg_catalog.db.table1 WHERE age IS NOT NULL;
```

#### DELETE with sub-queries

Use sub-queries to identify rows to delete:

```SQL
-- DELETE with IN sub-query
DELETE FROM iceberg_catalog.db.table1 WHERE id IN (SELECT id FROM temp_table WHERE expired = true);

-- DELETE with EXISTS sub-query
DELETE FROM iceberg_catalog.db.table1 t1 WHERE EXISTS (SELECT user_id FROM inactive_users t2 WHERE t2.user_id = t1.user_id);
```

## UPDATE

You can use the UPDATE statement to modify rows in an Iceberg table based on specified conditions. This feature is supported from v4.2 and later.

UPDATE is implemented using the Iceberg V2 **Merge-On-Read** model: each UPDATE atomically commits both a position-delete file (marking the old rows) and a new data file (containing the updated rows) in a single Iceberg snapshot. Readers always observe either the pre-UPDATE or post-UPDATE state, never an intermediate one, and the resulting table remains interoperable with Spark and other Iceberg-aware engines.

### Syntax

```SQL
[WITH <with_query> [, ...]]
UPDATE <table_name> [FOR VERSION AS OF <branch_name>]
SET <column_name> = <expression> [, <column_name> = <expression> ...]
WHERE <condition>
```

### Parameters

- `table_name`: The name of the Iceberg table you want to update. You can use:
  - Fully qualified name: `catalog_name.database_name.table_name`
  - Database-qualified name (after setting catalog): `database_name.table_name`
  - Table name only (after setting catalog and database): `table_name`

- `column_name = expression`: The target column and the new value. The expression may reference other columns in the same row and any supported scalar functions.

- `branch_name`: The branch to update. The rows are read from the branch and the change is committed to it. It must be a branch, not a tag.

- `with_query`: Common table expressions that `condition` can reference.

- `condition`: The predicate that identifies which rows to update. The supported operators match those of `DELETE` (comparison, logical, `IN`/`NOT IN`, `BETWEEN`, `LIKE`, `IS NULL`/`IS NOT NULL`, and `IN`/`EXISTS` sub-queries).

### Usage notes

- Only Iceberg tables with **format version 2** are supported. UPDATE on V1, V3, and V4 tables is rejected the query analysis phase.
- A `WHERE` clause is **required** to prevent accidental full-table updates.
- Partition columns cannot be updated. Use `INSERT OVERWRITE` if you need to rewrite partition columns.
- The hidden metadata columns `_file` and `_pos` cannot be assigned in `SET`.
- `FROM` clauses are not allowed in UPDATE on Iceberg tables.
- `DEFAULT` values are not supported, because Iceberg V2 has no column-default semantics (initial-default / write-default are V3 features).
- Only Parquet-formatted Iceberg tables are supported, matching the existing Iceberg sink.
- Concurrent UPDATEs use **serializable isolation**: at commit time the system re-checks the data files against the read snapshot, and a conflicting concurrent write causes the UPDATE to fail rather than silently overwriting.

### Examples

#### Basic UPDATE

Update a single column with a literal value:

```SQL
UPDATE iceberg_catalog.db.table1 SET status = 'inactive' WHERE id = 3;
```

#### UPDATE multiple columns

Update multiple columns in one statement:

```SQL
UPDATE iceberg_catalog.db.table1
SET status = 'archived', archived_at = '2026-05-21'
WHERE last_login < '2024-01-01';
```

#### UPDATE with an expression

The new value can be computed from the row's existing columns:

```SQL
UPDATE iceberg_catalog.db.table1
SET salary = salary * 1.05
WHERE department = 'engineering';
```

#### UPDATE with IN and logical operators

```SQL
UPDATE iceberg_catalog.db.table1
SET status = 'flagged'
WHERE id IN (18, 20, 22);

UPDATE iceberg_catalog.db.table1
SET status = 'inactive'
WHERE age > 60 OR last_login IS NULL;
```

#### UPDATE with a sub-query in the WHERE clause

```SQL
UPDATE iceberg_catalog.db.orders
SET state = 'cancelled'
WHERE customer_id IN (SELECT id FROM inactive_customers);
```

#### UPDATE setting NULL

```SQL
UPDATE iceberg_catalog.db.table1
SET email = NULL
WHERE email_verified = false;
```

### Monitoring

Each UPDATE statement against an Iceberg table emits the following FE-side metrics. They share the `iceberg_*` namespace with the existing `iceberg_write_*` and `iceberg_delete_*` metrics, and can be scraped via the standard FE metrics endpoint. See [Metrics](../../../administration/management/monitoring/metric_details/i-p.md) for full per-metric documentation.

| Metric                             | Unit        | Labels | Description |
| ---------------------------------- | ----------- | ------ | ----------- |
| `iceberg_update_total`             | Count       | `status` (`success`, `failed`), `reason` (`none`, `timeout`, `oom`, `access_denied`, `unknown`) | Total number of Iceberg UPDATE tasks, incremented by 1 after each task ends. |
| `iceberg_update_duration_ms_total` | Millisecond | — | Total execution time of Iceberg UPDATE tasks. |
| `iceberg_update_rows`              | Rows        | — | Total number of rows affected by Iceberg UPDATE tasks (counted once per row, not per file). |
| `iceberg_update_bytes`             | Bytes       | `file_type` (`data`, `position_delete`) | Total bytes written by Iceberg UPDATE, split between new data files and position-delete files. |
| `iceberg_update_files`             | Count       | `file_type` (`data`, `position_delete`) | Total number of files written by Iceberg UPDATE, split between new data files and position-delete files. |

## MERGE INTO

You can use the MERGE INTO statement to conditionally update, delete, and insert rows of an Iceberg table in a single atomic statement, based on whether each row of a source relation matches the target table. This feature is supported from v4.2 and later.

MERGE INTO reuses the same Iceberg V2 **Merge-On-Read** commit path as UPDATE: matched rows that are updated or deleted produce position-delete files, while updated rows and newly inserted rows produce new data files, and all of them are committed together in a single Iceberg snapshot. Readers always observe either the pre-MERGE or post-MERGE state, never an intermediate one, and the resulting table remains interoperable with Spark and other Iceberg-aware engines.

### Syntax

```SQL
MERGE INTO <target_table> [FOR VERSION AS OF <branch_name>] [ [AS] <target_alias> ]
USING <source_relation> [ [AS] <source_alias> ]
ON <merge_condition>
[ WHEN MATCHED [ AND <condition> ] THEN { UPDATE SET <column_name> = <expression> [, ...] | DELETE } ]
[ ... ]
[ WHEN NOT MATCHED [ AND <condition> ] THEN { INSERT (<column_name> [, ...]) VALUES (<expression> [, ...]) | INSERT * } ]
[ ... ]
```

### Parameters

- `target_table`: The Iceberg table to modify. You can use:
  - Fully qualified name: `catalog_name.database_name.table_name`
  - Database-qualified name (after setting catalog): `database_name.table_name`
  - Table name only (after setting catalog and database): `table_name`

- `branch_name`: The branch to merge into. The target rows are read from the branch and the change is committed to it. It must be a branch, not a tag.

- `source_relation`: The data source that drives the merge. It can be a table, a view, or a parenthesized sub-query. Give it an alias when the `ON` condition or the `WHEN` clauses reference its columns.

- `merge_condition`: The `ON` predicate that decides whether a target row and a source row match. It typically joins the target and source on a key column.

- `WHEN MATCHED [AND <condition>] THEN ...`: Applies to target rows that match a source row. The action is either `UPDATE SET` (rewrite the listed columns) or `DELETE` (remove the matched row). You can write multiple `WHEN MATCHED` clauses, each with an optional additional `AND <condition>`; for a given row, the first clause whose condition holds is applied.

- `WHEN NOT MATCHED [AND <condition>] THEN ...`: Applies to source rows that match no target row. The action inserts a new row, either with an explicit column and value list (`INSERT (...) VALUES (...)`) or with `INSERT *`, which maps every target column from the source column of the same name.

### Usage notes

- Only Iceberg tables with **format version 2** are supported. MERGE INTO on V1, V3, and V4 tables, or on non-Iceberg tables (for example, native OLAP tables), is rejected during query analysis.
- At least one `WHEN` clause is required.
- Each target row must be matched by **at most one** source row. If a target row matches more than one source row, the statement fails at runtime rather than applying an ambiguous change. Deduplicate or aggregate the source in advance when necessary.
- Partition columns cannot be updated in a `WHEN MATCHED ... THEN UPDATE` clause.
- The hidden metadata columns `_file` and `_pos` cannot be assigned in `UPDATE SET` or targeted by `INSERT`.
- `DEFAULT` values are not supported, because Iceberg V2 has no column-default semantics.
- In `INSERT (...) VALUES (...)`, the number of values must match the number of listed columns, and a column may not be listed more than once.
- An unconditional `WHEN MATCHED` clause must be the last of the `WHEN MATCHED` clauses, and an unconditional `WHEN NOT MATCHED` clause must be the last of the `WHEN NOT MATCHED` clauses.
- `INSERT *` requires the source to be referenceable by a name: either an explicit alias, or a bare table (in which case the table name is used). When the source is a sub-query, an explicit alias is required.
- Only Parquet-formatted Iceberg tables are supported, matching the existing Iceberg sink.

### Examples

The following examples target the Iceberg table `iceberg_catalog.db.t_merge`, which has columns `id`, `name`, `age`, and `salary`.

#### Upsert (UPDATE matched rows, INSERT new rows)

The most common MERGE pattern updates rows that already exist and inserts rows that do not:

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING source_updates AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET name = s.name, age = s.age, salary = s.salary
WHEN NOT MATCHED THEN INSERT (id, name, age, salary) VALUES (s.id, s.name, s.age, s.salary);
```

#### UPDATE matched rows only

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING (SELECT 3 AS id, 'UPDATED' AS name, 75000 AS salary) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET name = s.name, salary = s.salary;
```

#### DELETE matched rows

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING (SELECT 2 AS id) AS s
ON t.id = s.id
WHEN MATCHED THEN DELETE;
```

#### INSERT rows that have no match

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING (SELECT 10 AS id, 'Frank' AS name, 40 AS age, 80000 AS salary) AS s
ON t.id = s.id
WHEN NOT MATCHED THEN INSERT (id, name, age, salary) VALUES (s.id, s.name, s.age, s.salary);
```

#### Conditional clauses

Add `AND <condition>` to a `WHEN` clause to choose an action per row. A common use case is applying a change stream (CDC): the source `t_changes` carries an `op` column that marks each row as an update, delete, or insert, and one MERGE statement dispatches all three:

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING iceberg_catalog.db.t_changes AS s
ON t.id = s.id
WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED AND s.op = 'UPDATE' THEN UPDATE SET name = s.name, age = s.age, salary = s.salary
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT (id, name, age, salary) VALUES (s.id, s.name, s.age, s.salary);
```

#### INSERT *

When the source exposes columns with the same names as the target, `INSERT *` inserts all target columns without listing them. The source must be referenceable by a name; a sub-query source must be aliased:

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING source_new_rows AS s
ON t.id = s.id
WHEN NOT MATCHED THEN INSERT *;
```

### Monitoring

A MERGE INTO statement that writes to the Iceberg table emits the following FE-side metrics after its commit. A no-op MERGE that produces no files — for example, an empty source, or every matched/not-matched row filtered out so that no action applies — is skipped without a commit and does not increment these counters. They share the `iceberg_*` namespace with the existing `iceberg_write_*`, `iceberg_delete_*`, and `iceberg_update_*` metrics, and can be scraped via the standard FE metrics endpoint. See [Metrics](../../../administration/management/monitoring/metric_details/i-p.md) for full per-metric documentation.

| Metric                            | Unit        | Labels | Description |
| --------------------------------- | ----------- | ------ | ----------- |
| `iceberg_merge_total`             | Count       | `status` (`success`, `failed`), `reason` (`none`, `timeout`, `oom`, `access_denied`, `unknown`) | Total number of Iceberg MERGE INTO tasks, incremented by 1 after each task ends. |
| `iceberg_merge_duration_ms_total` | Millisecond | — | Total execution time of Iceberg MERGE INTO tasks. |
| `iceberg_merge_rows`              | Rows        | `file_type` (`data`, `position_delete`) | Total number of rows processed by Iceberg MERGE INTO, split by file type. `position_delete` counts target rows hit by UPDATE or DELETE (added as position deletes); `data` counts data rows written (updated rows plus inserts). |
| `iceberg_merge_bytes`             | Bytes       | `file_type` (`data`, `position_delete`) | Total bytes written by Iceberg MERGE INTO, split between new data files and position-delete files. |
| `iceberg_merge_files`             | Count       | `file_type` (`data`, `position_delete`) | Total number of files written by Iceberg MERGE INTO, split between new data files and position-delete files. |

## TRUNCATE

You can use the TRUNCATE TABLE statement to quickly delete all data from Iceberg tables. Truncating specific partitions (`TRUNCATE TABLE ... PARTITION`) is not supported for Iceberg tables.

### Syntax

```SQL
TRUNCATE TABLE <table_name>
```

### Parameters

- `table_name`: The name of the Iceberg table that you want to truncate data from. You can use:
  - Fully qualified name: `catalog_name.database_name.table_name`
  - Database-qualified name (after setting catalog): `database_name.table_name`
  - Table name only (after setting catalog and database): `table_name`

### Examples

#### Example 1: Truncate a table using fully qualified name

```SQL
TRUNCATE TABLE iceberg_catalog.my_db.my_table;
```

#### Example 2: Truncate a table after setting catalog

```SQL
SET CATALOG iceberg_catalog;
TRUNCATE TABLE my_db.my_table;
```

#### Example 3: Truncate a table after setting catalog and database

```SQL
SET CATALOG iceberg_catalog;
USE my_db;
TRUNCATE TABLE my_table;
```
