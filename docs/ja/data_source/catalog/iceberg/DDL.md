---
sidebar_position: 50
displayed_sidebar: docs
description: "StarRocks Iceberg Catalog のデータベース、テーブル、ビュー作成を含む DDL 操作。"
keywords: ['iceberg', 'ddl', 'create table', 'alter table', 'create database', 'drop table', 'create view', 'alter view']
products: [oss, enterprise, cloud, anywhere]
---

# Iceberg DDL 操作

StarRocks Iceberg Catalog は、データベース、テーブル、ビューの作成と管理を含む、さまざまなデータ定義言語 (DDL) 操作をサポートしています。

DDL 操作を実行するには、適切な権限が必要です。権限の詳細については、以下を参照してください。[権限](../../../administration/user_privs/authorization/privilege_item.md)。

## CREATE DATABASE

Iceberg カタログにデータベースを作成します。この機能は v3.1 以降でサポートされています。

### 構文

```SQL
CREATE DATABASE [IF NOT EXISTS] <database_name>
[PROPERTIES ("location" = "<prefix>://<path_to_database>/<database_name.db>/")]
```

### パラメータ

`location`: データベースが作成されるファイルパスを指定します。HDFS とクラウドストレージの両方がサポートされています。指定しない場合、データベースは Iceberg カタログのデフォルトのファイルパスに作成されます。

`prefix` はストレージシステムによって異なります。

- HDFS: `hdfs`
- Google GCS: `gs`
- Azure Blob Storage (HTTP): `wasb`
- Azure Blob Storage (HTTPS): `wasbs`
- Azure Data Lake Storage Gen1: `adl`
- Azure Data Lake Storage Gen2 (HTTP): `abfs`
- Azure Data Lake Storage Gen2 (HTTPS): `abfss`
- AWS S3 または S3 互換ストレージ: `s3`

### 例

```SQL
CREATE DATABASE iceberg_db
PROPERTIES ("location" = "s3://my_bucket/iceberg_db/");
```

## DROP DATABASE

Iceberg カタログから空のデータベースを削除します。この機能は v3.1 以降でサポートされています。

:::note
空のデータベースのみを削除できます。データベースを削除しても、リモートストレージ内のファイルパスは削除されません。
:::

### 構文

```SQL
DROP DATABASE [IF EXISTS] <database_name>
```

### 例

```SQL
DROP DATABASE iceberg_db;
```

## CREATE TABLE

Iceberg データベースにテーブルを作成します。この機能は v3.1 以降でサポートされています。

### 構文

```SQL
CREATE TABLE [IF NOT EXISTS] [database.]table_name
(
    column_definition1[, column_definition2, ...],
    partition_column_definition1, partition_column_definition2, ...
)
[partition_desc]
[ORDER BY sort_desc]
[PROPERTIES ("key" = "value", ...)]
[AS SELECT query]
```

### パラメータ

#### `column_definition`

```SQL
col_name col_type [COMMENT 'comment'] [DEFAULT default_value]
```

:::note
すべての非パーティション列は、デフォルト値として `NULL` を使用する必要があります。パーティション列は非パーティション列の後に定義する必要があり、デフォルト値として `NULL` を使用することはできません。
:::

##### デフォルト値

v4.1 以降、StarRocks は Iceberg テーブルの列にデフォルト値を設定することをサポートしています。この機能には Iceberg フォーマットバージョン 3 以降が必要です。

**使用法:**

- **書き込み時の埋め込み**: INSERT ステートメントを実行する際、列に値が指定されていない場合、システムは自動的にその列のデフォルト値を使用します。
- **スキーマ進化時の埋め込み**: 既存のテーブルに新しい列が追加された場合、古いデータファイル（新しい列を含まない）を読み取ると、新しい列のデフォルト値が使用されます。

**構文:**

```SQL
col_name col_type DEFAULT default_value
```

**要件:**

- テーブルは Iceberg フォーマットバージョン 3 以降を使用する必要があります。
- 数値型 (INT, BIGINT, FLOAT, DOUBLE)、BOOLEAN、STRING、および DATE/TIMESTAMP 型のデフォルト値は引用符で囲む必要があります。例: `DEFAULT "18"`、`DEFAULT "100.0"`、`DEFAULT "true"`。

**例:**

- **デフォルト値を持つテーブルを作成する:**

```SQL
CREATE TABLE user_info (
    id INT,
    name STRING,
    age INT DEFAULT "18",
    score DOUBLE DEFAULT "100.0",
    status STRING DEFAULT 'active',
    is_active BOOLEAN DEFAULT "true"
) PROPERTIES ("format-version" = "3");
```

- **デフォルト値を持つ列を追加する:**

```SQL
ALTER TABLE user_info ADD COLUMN bonus DOUBLE DEFAULT "50.5";
```

- **列のデフォルト値を変更する:**

```SQL
ALTER TABLE user_info MODIFY COLUMN status STRING DEFAULT "inactive";
```

#### `partition_desc`

```SQL
PARTITION BY (partition_expr[, partition_expr...])
```

各 `partition_expr` は次のいずれかです:

- `column_name` (同一性変換)
- `transform_expr(column_name)`
- `transform_expr(column_name, parameter)`

StarRocks は、次のパーティション変換をサポートしています: identity（列名または `identity()`）、`year()`、`month()`、`day()`、`hour()`、`truncate()`、`bucket()`、および `void()`。その他の変換を使用するとエラーが返されます。

:::note
パーティション列は、FLOAT、DOUBLE、DECIMAL、DATETIME を除くすべてのデータ型をサポートしています。
:::

#### `ORDER BY`

Iceberg テーブルのソートキーを指定します。この機能は v4.0 以降でサポートされています。

```SQL
ORDER BY (column_name [ASC | DESC] [NULLS FIRST | NULLS LAST], ...)
```

#### `PROPERTIES`

主要なテーブルプロパティ:

- `location`: テーブルのファイルパス。データベースレベルのロケーションなしで AWS Glue を使用する場合に必須です。
- `file_format`: ファイル形式。`parquet` (デフォルト) のみがサポートされています。
- `compression_codec`: 圧縮アルゴリズム。オプション: SNAPPY, GZIP, ZSTD, LZ4 (デフォルト: `zstd`)。
- `format-version`: テーブルの Iceberg フォーマットバージョン。オプション: `1`, `2`, `3`, `4` (デフォルト: `2`)。フォーマットバージョン 4 は v26.4 以降でサポートされており、StarRocks はフォーマットバージョン 4 のテーブルをフォーマットバージョン 3 のテーブルと同じように読み書きします。Iceberg はフォーマットバージョン 4 のテーブルのマニフェストを Parquet ファイルとして書き込みます。フォーマットバージョン 4 のテーブルの location には `s3://` や `hdfs://` などの URI スキームが必要なため、location にスキームがないテーブルはフォーマットバージョン 4 にアップグレードできません。
<<<<<<< StarRocks
- `write.metadata.metrics.default`: StarRocks がデータファイルに書き込む列統計のデフォルトの metrics モード。オプション: `none`, `counts`, `truncate(N)`, `full` (デフォルト: `truncate(16)`)。`none` は統計を書き込まず、`counts` は値の数と NULL の数のみを書き込み、`truncate(N)` は上下限も書き込み、STRING と BINARY の上下限を N 文字 (バイト) に切り詰めます。`full` は切り詰めない上下限を書き込みます。このプロパティは v4.2.1 以降でサポートされています。
- `write.metadata.metrics.column.<col>`: 列 `<col>` の metrics モード。デフォルトを上書きします。オプションは `write.metadata.metrics.default` と同じです。このプロパティは v4.2.1 以降でサポートされています。
- `write.metadata.metrics.max-inferred-column-defaults`: `write.metadata.metrics.default` が設定されていない場合、先頭の N 列のみがデフォルトの `truncate(16)` を使用し、残りの列は `none` になります (デフォルト: `100`)。このプロパティは v4.2.1 以降でサポートされています。
- `identifier-fields`: 行を識別する列名をカンマ区切りで指定します。Iceberg スキーマの identifier fields として保存されます。各列は、FLOAT と DOUBLE 以外のプリミティブ型で、トップレベルの `NOT NULL` 列である必要があります。このプロパティは CREATE TABLE でのみ設定できます。このプロパティは v4.2.1 以降でサポートされています。
=======
- `write.metadata.metrics.default`: StarRocks がデータファイルに書き込む列統計のデフォルトの metrics モード。オプション: `none`, `counts`, `truncate(N)`, `full` (デフォルト: `truncate(16)`)。`none` は統計を書き込まず、`counts` は値の数と NULL の数のみを書き込み、`truncate(N)` は上下限も書き込み、STRING と BINARY の上下限を N 文字 (バイト) に切り詰めます。`full` は切り詰めない上下限を書き込みます。
- `write.metadata.metrics.column.<col>`: 列 `<col>` の metrics モード。デフォルトを上書きします。オプションは `write.metadata.metrics.default` と同じです。
- `write.metadata.metrics.max-inferred-column-defaults`: `write.metadata.metrics.default` が設定されていない場合、先頭の N 列のみがデフォルトの `truncate(16)` を使用し、残りの列は `none` になります (デフォルト: `100`)。
- `write.distribution-mode`: `range` に設定され、テーブルにソート順がある場合、各ノードは自身の書き込むすべてのデータをソートし、ソートキーによるフィルタでファイルをスキップできるようにします。異なるノード、または同じノードの異なる writer が書き込んだファイルは重なる場合があります。[`enable_iceberg_write_distribution_mode`](../../../sql-reference/System_variable.md#enable_iceberg_write_distribution_mode) が `true` の場合にのみ有効です。その他の値は書き込みに影響しません。
- `identifier-fields`: 行を識別する列名をカンマ区切りで指定します。Iceberg スキーマの identifier fields として保存されます。各列は、FLOAT と DOUBLE 以外のプリミティブ型で、トップレベルの `NOT NULL` 列である必要があります。このプロパティは CREATE TABLE でのみ設定できます。
>>>>>>> celerdata-enterprise

### 例

- **非パーティションテーブルを作成する:**

```SQL
CREATE TABLE unpartition_tbl
(
    id int,
    score double
);
```

- **パーティションテーブルを作成する:**

```SQL
CREATE TABLE partition_tbl
(
    action varchar(20),
    id int,
    dt date
)
PARTITION BY (id, dt);
```

- **隠しパーティションを持つテーブルを作成する:**

```SQL
CREATE TABLE hidden_partition_tbl
(
    action VARCHAR(20),
    id INT,
    dt DATE
)
PARTITION BY bucket(id, 10), year(dt);
```

- **CREATE TABLE AS SELECT:**

```SQL
CREATE TABLE new_tbl
PARTITION BY (id, dt)
AS SELECT * FROM existing_tbl;
```

## パーティション仕様を進化させるための ALTER TABLE

パーティション列を追加または削除して、Iceberg テーブルのパーティション仕様を変更します。

### 構文

```SQL
ALTER TABLE [catalog.][database.]table_name
ADD PARTITION COLUMN partition_expr [, partition_expr ...];

ALTER TABLE [catalog.][database.]table_name
DROP PARTITION COLUMN partition_expr [, partition_expr ...];

ALTER TABLE [catalog.][database.]table_name
REPLACE PARTITION COLUMN old_partition_expr WITH new_partition_expr;
```

サポートされている `partition_expr` 形式:

- 列名 (同一性変換)
- 変換式: `year()`、`month()`、`day()`、`hour()`、`truncate()`、`bucket()`

### 例

- **パーティション列を追加する:**

```SQL
ALTER TABLE sales_data
ADD PARTITION COLUMN month(sale_date), bucket(customer_id, 10);
```

- **パーティション列を削除する:**

```SQL
ALTER TABLE sales_data
DROP PARTITION COLUMN day(sale_date);
```

- **パーティション列を置き換える:**

```SQL
ALTER TABLE sales_data
REPLACE PARTITION COLUMN day(sale_date) WITH month(sale_date);
```

## ネストされたフィールドを追加または削除するための ALTER TABLE

STRUCT 列、またはその中にネストされた STRUCT にフィールドを追加、または削除します。

```SQL
ALTER TABLE [catalog.][database.]table_name MODIFY COLUMN column_name
ADD FIELD field_path field_type [FIRST | AFTER field_name];

ALTER TABLE [catalog.][database.]table_name MODIFY COLUMN column_name
DROP FIELD field_path;
```

`field_path` は列内のフィールドへのパスです (例: `c2.v3`)。ARRAY の要素には `[*]` を使用します (例: `c2.[*].v3`)。

:::note
Hive metastore を使用する Catalog では、metastore が互換性のない列タイプの変更を許可しないように設定されている場合 (`hive.metastore.disallow.incompatible.col.type.changes`)、変更は metastore によって拒否されます。
:::

**例:**

列 `fx` が `STRUCT<c1 INT, c2 ARRAY<STRUCT<v1 INT>>>` であるとします。

```SQL
-- ARRAY c2 内の STRUCT にフィールド v2 を追加します
ALTER TABLE t MODIFY COLUMN fx ADD FIELD c2.[*].v2 STRING AFTER v1;
-- フィールド c1 を削除します
ALTER TABLE t MODIFY COLUMN fx DROP FIELD c1;
```

## DROP TABLE

Iceberg テーブルを削除します。この機能は v3.1 以降でサポートされています。

テーブルを削除しても、リモートストレージ内のファイルパスとデータはデフォルトでは削除されません。

### 構文

```SQL
DROP TABLE [IF EXISTS] <table_name> [FORCE]
```

### パラメータ

- `FORCE`: 指定すると、リモートストレージ内のテーブルデータは削除されますが、ファイルパスは保持されます。

### 例

```SQL
DROP TABLE iceberg_db.sales_data;

-- テーブルとそのデータを強制的に削除
DROP TABLE iceberg_db.temp_data FORCE;
```

## CREATE VIEW

Iceberg ビューを作成します。この機能は v3.5 以降でサポートされています。PROPERTIES を使用した Iceberg ビューの作成は v4.0.3 以降でサポートされています。

### 構文

```SQL
CREATE VIEW [IF NOT EXISTS]
[<catalog>.<database>.]<view_name>
(
    <column_name> [COMMENT 'column comment']
    [, <column_name> [COMMENT 'column comment'], ...]
)
[COMMENT 'view comment']
[PROPERTIES ("key" = "value", ...)]
AS <query_statement>
```

### 例

- **通常のIcebergビューを作成します:**

```SQL
CREATE VIEW IF NOT EXISTS iceberg_db.sales_summary AS
SELECT region, SUM(amount) as total_sales
FROM iceberg_db.sales
GROUP BY region;
```

- **プロパティを持つIcebergビューを作成します:**

```SQL
CREATE VIEW IF NOT EXISTS iceberg_db.sales_summary
PROPERTIES (
  "key1" = "value1"
)
AS
SELECT region, SUM(amount) as total_sales
FROM iceberg_db.sales
GROUP BY region;
```

## ALTER VIEWでStarRocks方言を更新

既存のIcebergビューにStarRocks方言を追加または変更します。この機能はv3.5以降でサポートされています。

:::note
各Icebergビューに対して定義できるStarRocks方言は1つだけです。
:::

### 構文

```SQL
ALTER VIEW [<catalog>.<database>.]<view_name>
(
    <column_name> [, <column_name>]
)
{ ADD | MODIFY } DIALECT
<query_statement>
```

### 例

- **StarRocks方言を追加:**

```SQL
ALTER VIEW iceberg_db.spark_view ADD DIALECT
SELECT k1, k2 FROM iceberg_db.source_table;
```

- **StarRocks方言を変更:**

```SQL
ALTER VIEW iceberg_db.spark_view MODIFY DIALECT
SELECT k1, k2, k3 FROM iceberg_db.source_table;
```
