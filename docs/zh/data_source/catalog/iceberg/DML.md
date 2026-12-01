---
sidebar_position: 60
displayed_sidebar: docs
description: "StarRocks Iceberg catalog 支持 DML 操作，包括向 Iceberg 表插入数据。"
toc_max_heading_level: 5
keywords: ['iceberg', 'dml', 'insert', 'sink data', 'overwrite']
products: [oss, enterprise, cloud, anywhere]
---

# Iceberg DML 操作

本文档介绍 StarRocks 中 Iceberg catalog 的数据操作语言（DML）操作，包括向 Iceberg 表中插入数据。

您必须具有适当的权限才能执行 DML 操作。有关权限的更多信息，请参阅[权限](../../../administration/user_privs/authorization/privilege_item.md)。

---

## INSERT

向 Iceberg 表中插入数据。此功能从 v3.1 开始支持。

与 StarRocks 的内部表类似，如果您在 Iceberg 表上具有 [INSERT](../../../administration/user_privs/authorization/privilege_item.md#table) 权限，您可以使用 [INSERT](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) 语句将 StarRocks 表的数据下沉到该 Iceberg 表（目前仅支持 Parquet 格式的 Iceberg 表）。

<<<<<<< HEAD
=======
对于 Parquet 数据文件，StarRocks 支持 Iceberg 表属性 `write.parquet.page-size-bytes`、`write.parquet.dict-size-bytes` 和 `write.parquet.row-group-size-bytes`。每个值必须是大于 0 且不超过 2,147,483,647 字节的整数；无效值会导致写入失败。未设置属性时，StarRocks 使用写入器默认值：数据页和字典页均为 1 MiB，行组为 128 MiB。这些属性不用于配置位置删除文件。

对于 Parquet 数据文件，可以通过 Iceberg 表属性 `write.parquet.compression-level` 设置整数压缩级别。ZSTD 支持 -131072 至 22，GZIP 支持 -1 至 9，Brotli 支持 0 至 11。其他压缩算法不支持显式设置级别。无效值会导致写入失败。未设置该属性时，Parquet 写入器使用所选压缩算法的默认级别。此级别不适用于位置删除文件。

:::caution

StarRocks 会依据会话时区将 Iceberg `timestamptz`（`TIMESTAMP WITH TIME ZONE`）列及其分区转换统一以 UTC 编码写入。由于 StarRocks 内部使用不带偏移量的 `DATETIME` 表示 `timestamptz`，在夏令时（DST）回拨重叠时段内对应同一本地时间的两个不同 UTC 时刻（例如 `America/New_York` 时区下的 `2026-11-01 05:30Z` 与 `06:30Z`），在 `INSERT ... SELECT` 过程中会物化为相同的本地 `DATETIME` 并按较早时刻写入；如需跨 DST 回拨准确保留原始时刻，请设置 `time_zone = 'UTC'`。滚动升级至包含该修复的版本时，请先升级 BE 节点再升级 FE 节点，否则已升级的 FE 可能会将 `__iceberg_transform_timestamptz_identity` 下发至旧版本 BE，导致写入按 `timestamptz` 分区的 Iceberg 表失败。如果此前写入作业中存在通过 `CONVERT_TZ(..., 'UTC')` 手动转换时区的临时规避写法，请在升级完成后移除，以免发生重复时区转换。

:::

>>>>>>> 46a2a92 ([BugFix] Encode Iceberg timestamptz columns and partition transforms in UTC on write (#84700))
### 语法

```SQL
INSERT {INTO | OVERWRITE} <table_name>
[ (column_name [, ...]) ]
{ VALUES ( { expression | DEFAULT } [, ...] ) [, ...] | query }

-- 如果要将数据下沉到指定的分区，请使用以下语法：
INSERT {INTO | OVERWRITE} <table_name>
PARTITION (par_col1=<value> [, par_col2=<value>...])
{ VALUES ( { expression | DEFAULT } [, ...] ) [, ...] | query }
```

:::note

分区列允许 `NULL` 值。分区值为 `NULL` 的行会写入分区值为 `NULL` 的分区。

:::

### 参数

#### INTO

将 StarRocks 表的数据追加到 Iceberg 表中。

#### OVERWRITE

用 StarRocks 表的数据覆盖 Iceberg 表的现有数据。仅覆盖写入了新数据的分区，其他分区保持不变。该行为与变量 `dynamic_overwrite` 无关，该变量对 Iceberg 表不生效。对于非分区表，所有现有数据都会被替换。如果查询未返回任何行，则不会覆盖任何数据，非分区表也是如此。

#### column_name

要加载数据的目标列的名称。您可以指定一个或多个列。如果指定多个列，请用逗号（`,`）分隔。您只能指定 Iceberg 表中实际存在的列，并且您指定的目标列必须包括 Iceberg 表的分区列。无论目标列名称是什么，您指定的目标列按顺序与 StarRocks 表的列一一对应。如果未指定目标列，数据将加载到 Iceberg 表的所有列中。如果 StarRocks 表的非分区列无法映射到 Iceberg 表的任何列，StarRocks 会将默认值 `NULL` 写入 Iceberg 表列。如果 INSERT 语句包含的查询语句返回的列类型与目标列的数据类型不匹配，StarRocks 会对不匹配的列进行隐式转换。如果转换失败，将返回语法解析错误。

#### expression

为目标列分配值的表达式。

#### DEFAULT

为目标列分配默认值。

#### query

其结果将加载到 Iceberg 表中的查询语句。它可以是 StarRocks 支持的任何 SQL 语句。

#### PARTITION

要加载数据的分区。您必须在此属性中指定 Iceberg 表的所有分区列。您在此属性中指定的分区列可以与您在表创建语句中定义的分区列顺序不同。如果 Iceberg 表的分区规范包含非 identity 转换（例如 `day()` 或 `bucket()`），则不支持 PARTITION 子句。如果指定此属性，则不能指定 `column_name` 属性。

### 示例

1. 向 `partition_tbl_1` 表中插入三行数据：

   ```SQL
   INSERT INTO partition_tbl_1
   VALUES
       ("buy", 1, "2023-09-01"),
       ("sell", 2, "2023-09-02"),
       ("buy", 3, "2023-09-03");
   ```

2. 将包含简单计算的 SELECT 查询结果插入到 `partition_tbl_1` 表中：

   ```SQL
   INSERT INTO partition_tbl_1 (id, action, dt) SELECT 1+1, 'buy', '2023-09-03';
   ```

3. 从 `partition_tbl_1` 表中读取数据的 SELECT 查询结果插入到同一表中：

   ```SQL
   INSERT INTO partition_tbl_1 SELECT 'buy', 1, date_add(dt, INTERVAL 2 DAY)
   FROM partition_tbl_1
   WHERE id=1;
   ```

4. 将 SELECT 查询结果插入到 `partition_tbl_2` 表中满足 `dt='2023-09-01'` 和 `id=1` 两个条件的分区：

   ```SQL
   INSERT INTO partition_tbl_2 SELECT 'order', 1, '2023-09-01';
   ```

   或

   ```SQL
   INSERT INTO partition_tbl_2 partition(dt='2023-09-01',id=1) SELECT 'order';
   ```

5. 用 `close` 覆盖 `partition_tbl_1` 表中满足 `dt='2023-09-01'` 和 `id=1` 两个条件的分区中的所有 `action` 列值：

   ```SQL
   INSERT OVERWRITE partition_tbl_1 SELECT 'close', 1, '2023-09-01';
   ```

   或

   ```SQL
   INSERT OVERWRITE partition_tbl_1 partition(dt='2023-09-01',id=1) SELECT 'close';
   ```

## DELETE

您可以使用 DELETE 语句根据指定条件从 Iceberg 表中删除数据。此功能在 StarRocks v4.1 及更高版本中受支持。`WITH` 子句、`USING` 子句和 `FOR VERSION AS OF` 自 v4.2 起支持。必须指定 WHERE 子句，且不支持 PARTITION 子句。

### 语法

```SQL
DELETE FROM <table_name> WHERE <condition>
```

### 参数

- `table_name`: 要删除数据的 Iceberg 表名称。您可以使用：
  - 完全限定名称：`catalog_name.database_name.table_name`
  - 数据库限定名称（设置 catalog 后）：`database_name.table_name`
  - 仅表名（设置 catalog 和数据库后）：`table_name`

- `condition`: 用于标识要删除哪些行的条件。可以包括：
  - 比较运算符：`=`、`!=`、`>`、`<`、`>=`、`<=`、`<>`
  - 逻辑运算符：`AND`、`OR`、`NOT`
  - `IN` 和 `NOT IN` 子句
  - `BETWEEN` 和 `LIKE` 运算符
  - `IS NULL` 和 `IS NOT NULL`
  - 带 `IN` 或 `EXISTS` 的子查询

### 示例

#### Basic DELETE 操作

使用简单条件删除行：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE id = 3;
```

#### 带 IN 和 NOT IN 的 DELETE

使用 IN 子句删除多行：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE id IN (18, 20, 22);
DELETE FROM iceberg_catalog.db.table1 WHERE id NOT IN (100, 101, 102);
```

#### 带逻辑运算符的 DELETE

组合多个条件：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE age > 30 AND salary < 70000;
DELETE FROM iceberg_catalog.db.table1 WHERE status = 'inactive' OR last_login < '2023-01-01';
```

#### 带模式匹配的 DELETE

使用 LIKE 进行基于模式的删除：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE name LIKE 'A%';
DELETE FROM iceberg_catalog.db.table1 WHERE email LIKE '%@example.com';
```

#### 带范围条件的 DELETE

使用 BETWEEN 进行基于范围的删除：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE age BETWEEN 30 AND 40;
DELETE FROM iceberg_catalog.db.table1 WHERE created_date BETWEEN '2023-01-01' AND '2023-12-31';
```

#### 带 NULL 检查的 DELETE

删除包含或不包含 NULL 值的行：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE name IS NULL;
DELETE FROM iceberg_catalog.db.table1 WHERE email IS NULL AND phone IS NULL;
DELETE FROM iceberg_catalog.db.table1 WHERE age IS NOT NULL;
```

#### 带子查询的 DELETE

使用子查询确定要删除的行：

```SQL
-- 带 IN 子查询的 DELETE
DELETE FROM iceberg_catalog.db.table1 WHERE id IN (SELECT id FROM temp_table WHERE expired = true);

-- 带 EXISTS 子查询的 DELETE
DELETE FROM iceberg_catalog.db.table1 t1 WHERE EXISTS (SELECT user_id FROM inactive_users t2 WHERE t2.user_id = t1.user_id);
```

## TRUNCATE

您可以使用 TRUNCATE TABLE 语句快速删除 Iceberg 表中的所有数据。Iceberg 表不支持清空指定分区（`TRUNCATE TABLE ... PARTITION`）。

### 语法

```SQL
TRUNCATE TABLE <table_name>
```

### 参数

- `table_name`: 要清空数据的 Iceberg 表名称。您可以使用：
  - 完全限定名称：`catalog_name.database_name.table_name`
  - 数据库限定名称（设置 catalog 后）：`database_name.table_name`
  - 仅表名（设置 catalog 和数据库后）：`table_name`

### 示例

#### 示例 1：使用完全限定名称清空表

```SQL
TRUNCATE TABLE iceberg_catalog.my_db.my_table;
```

#### 示例 2：设置 catalog 后清空表

```SQL
SET CATALOG iceberg_catalog;
TRUNCATE TABLE my_db.my_table;
```

#### 示例 3：设置 catalog 和数据库后清空表

```SQL
SET CATALOG iceberg_catalog;
USE my_db;
TRUNCATE TABLE my_table;
```

---
