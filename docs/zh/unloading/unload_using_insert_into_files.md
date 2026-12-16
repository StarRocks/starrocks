---
sidebar_position: 60
displayed_sidebar: docs
description: "From v3.2 onwards, StarRocks supports using the table function FILES() to define writable files in remote storage for data export."
products: [oss, enterprise]
---

# 使用 INSERT INTO FILES 导出数据

本文描述了如何使用 INSERT INTO FILES 将 StarRocks 数据导出至远程存储。

从 v3.2 版本开始，StarRocks 支持使用表函数 FILES() 在远程存储中定义可写（Writable）文件。您可以通过将 FILES() 与 INSERT 语句结合，将数据从 StarRocks 导出到远程存储。

与 StarRocks 支持的其他数据导出方法相比，使用 INSERT INTO FILES 导出提供了一个更统一、易于使用的接口。您可以使用与导入数据相同的语法直接将数据导出到远程存储。此外，该方法支持通过提取指定列的值将数据文件存储在不同的存储路径中，允许您将导出的数据进一步分区。

> **说明**
>
> 使用 INSERT INTO FILES 导出数据不支持将数据直接导出至本地文件系统，但您可以使用 NFS 将数据导出到本地文件。请参阅 [使用 NFS 导出到本地文件](#使用-nfs-导出到本地文件)。

## 准备工作

以下示例创建了一个名为 `unload` 的数据库和一个名为 `sales_records` 的表，作为以下教程中使用的数据对象。您也可以使用自己的数据作为替代。

```SQL
CREATE DATABASE unload;
USE unload;
CREATE TABLE sales_records(
    record_id     BIGINT,
    seller        STRING,
    store_id      INT,
    sales_time    DATETIME,
    sales_amt     DOUBLE
)
DUPLICATE KEY(record_id)
PARTITION BY date_trunc('day', sales_time)
DISTRIBUTED BY HASH(record_id);

INSERT INTO sales_records
VALUES
    (220313001,"Amy",1,"2022-03-13 12:00:00",8573.25),
    (220314002,"Bob",2,"2022-03-14 12:00:00",6948.99),
    (220314003,"Amy",1,"2022-03-14 12:00:00",4319.01),
    (220315004,"Carl",3,"2022-03-15 12:00:00",8734.26),
    (220316005,"Carl",3,"2022-03-16 12:00:00",4212.69),
    (220317006,"Bob",2,"2022-03-17 12:00:00",9515.88);
```

表 `sales_records` 包含了每个交易的交易 ID `record_id`、销售人员 `seller`、商店 ID `store_id`、时间 `sales_time` 和销售额 `sales_amt`。该表根据 `sales_time` 以日为单位分区。

此外，您还需要准备一个具有写权限的远程存储系统。以下示例使用了两种远程存储系统：

- 启用了简单验证的 HDFS 集群。
- 通过 IAM User 认证介入 AWS S3 储存空间。

有关 FILES() 支持的远程存储系统和认证方法，请参阅 [SQL参考 - FILES()](../sql-reference/sql-functions/table-functions/files.md)。

## 导出数据

INSERT INTO FILES 支持将数据导出到单个文件或多个文件。您可以通过为这些文件指定不同的存储路径来进一步分区。

在使用 INSERT INTO FILES 导出数据时，您必须通过设置 `compression` 属性手动设置压缩算法。有关数据导出支持的压缩算法，请参阅 [unload_data_param](../sql-reference/sql-functions/table-functions/files.md#unload_data_param)。

### 导出数据到多个文件

默认情况下，INSERT INTO FILES 会将数据导出到多个数据文件中，每个文件的大小为 1 GB。您可以使用`target_max_file_size` 属性配置文件大小, 单位是 Byte。

以下示例将 `sales_records` 中的所有数据行导出为路径 **/unload/data1/** 下的多个 Parquet 文件。每个文件的大小为 1 KB。`path` 始终指定一个目录：如果它不以 `/` 结尾，StarRocks 会自动补上，并自行命名该目录下的文件。如需指定文件名，请参阅[自定义导出文件名](#自定义导出文件名)。

:::note

此处将 `target_max_file_size` 设置为 1 KB 是为了通过小数据集演示导入到多个文件中。在生产环境中，强烈建议将该值设置在几百 MB 到几 GB 的范围内。

:::

- **导出至 S3：**

```SQL
INSERT INTO 
FILES(
    "path" = "s3://mybucket/unload/data1",
    "format" = "parquet",
    "compression" = "uncompressed",
    "target_max_file_size" = "1024", -- 1KB
    "aws.s3.access_key" = "xxxxxxxxxx",
    "aws.s3.secret_key" = "yyyyyyyyyy",
    "aws.s3.region" = "us-west-2"
)
SELECT * FROM sales_records;
```

- **导出至 HDFS：**

```SQL
INSERT INTO 
FILES(
    "path" = "hdfs://xxx.xx.xxx.xx:9000/unload/data1",
    "format" = "parquet",
    "compression" = "uncompressed",
    "target_max_file_size" = "1024", -- 1KB
    "hadoop.security.authentication" = "simple",
    "username" = "xxxxx",
    "password" = "xxxxx"
)
SELECT * FROM sales_records;
```

### 导出数据到不同路径下的多个文件

您还可以使用 `partition_by` 属性提取指定列的值，从而将数据文件分别存储到不同路径中。

以下示例将 `sales_records` 中的所有数据行导出为多个 Parquet 文件，存储在路径 **/unload/partitioned/** 下。这些文件存储在不同的子路径中，这些子路径根据列 `sales_time` 中的值来区分。

- **导出至 S3：**

```SQL
INSERT INTO 
FILES(
    "path" = "s3://mybucket/unload/partitioned/",
    "format" = "parquet",
    "compression" = "lz4",
    "partition_by" = "sales_time",
    "aws.s3.access_key" = "xxxxxxxxxx",
    "aws.s3.secret_key" = "yyyyyyyyyy",
    "aws.s3.region" = "us-west-2"
)
SELECT * FROM sales_records;
```

- **导出至 HDFS：**

```SQL
INSERT INTO 
FILES(
    "path" = "hdfs://xxx.xx.xxx.xx:9000/unload/partitioned/",
    "format" = "parquet",
    "compression" = "lz4",
    "partition_by" = "sales_time",
    "hadoop.security.authentication" = "simple",
    "username" = "xxxxx",
    "password" = "xxxxx"
)
SELECT * FROM sales_records;
```

### 导出数据到单个文件

要将数据导出到单个数据文件，您必须将 `single` 属性设置为 `true`。

以下示例将 `sales_records` 中的所有数据行导出为路径 **/unload/data2/** 下的单个 Parquet 文件。

- **导出至 S3：**

```SQL
INSERT INTO 
FILES(
    "path" = "s3://mybucket/unload/data2",
    "format" = "parquet",
    "compression" = "lz4",
    "single" = "true",
    "aws.s3.access_key" = "xxxxxxxxxx",
    "aws.s3.secret_key" = "yyyyyyyyyy",
    "aws.s3.region" = "us-west-2"
)
SELECT * FROM sales_records;
```

- **导出至 HDFS：**

```SQL
INSERT INTO 
FILES(
    "path" = "hdfs://xxx.xx.xxx.xx:9000/unload/data2",
    "format" = "parquet",
    "compression" = "lz4",
    "single" = "true",
    "hadoop.security.authentication" = "simple",
    "username" = "xxxxx",
    "password" = "xxxxx"
)
SELECT * FROM sales_records;
```

### 自定义导出文件名

默认情况下，导出文件的文件名以查询 ID 开头，因此每次导出都会写入新的文件。如需自行命名文件，请设置 `file_name_prefix` 属性。此时，`path` 指定的目录（如果指定了 `partition_by`，则为每个分区目录）中的文件按以下规则命名：

- 如果 `single` 为 `true`：`<file_name_prefix><n>.<扩展名>`，例如 `orders_20261013_0.csv`。
- 否则：`<file_name_prefix><instance>_<driver>_<n>.<扩展名>`，例如 `orders_20261013_0_1_0.csv`。其中 `<instance>` 和 `<driver>` 是标识写入该文件的写入方的编号。

`file_name_prefix` 只能包含字母、数字、下划线（`_`）、连字符（`-`）和英文句点（`.`）。设置 `file_name_prefix` 时，`path` 中的目录不能包含 `*`、`?`、`[`、`]`、`{`、`}`、`\` 或连续的斜杠（`//`），`partition_by` 的列名不能包含 `/`。

由于这些文件名不包含查询 ID，以下两种情况下导出会在写入任何数据之前失败：

- 目录（或任一分区目录）中已存在文件名以 `file_name_prefix` 开头的文件。名称以该前缀开头的目录不算在内。FE 节点通过列举目录查找这类文件，因此需要有列举 `path` 的权限。指定了 `partition_by` 时，FE 节点会对 `path` 下的每个分区目录各发一次列举请求，分区目录越多，检查耗时越长。`file://` 路径只需在 BE 和 CN 节点上挂载，因此 FE 不会列举它：只有 BE 或 CN 节点写入的文件已存在时导出才会失败，此时可能已经写入了其他文件，名称不同的已有文件也不会被发现。
- 集群中另一个 `path` 相同且 `file_name_prefix` 重叠（其中一个前缀以另一个开头）的导出仍在运行。该检查由 Leader FE 进行，无法发现通过不同的 `path` 写入同一位置的导出（例如用 `s3a://` 代替 `s3://`，或者 `path` 是本次导出的某个分区目录）、其他集群的导出，以及 Leader FE 切换前由原 Leader FE 发起的导出。

这类导出失败或被取消时，会等其写入任务停止后再返回，以免重新运行的导出写入的文件被这些写入任务删除。最多等待 30 秒。届时仍未停止的写入任务（例如其所在的 BE 或 CN 节点无法访问）仍可能替换或删除重新运行的导出写入的同名文件。如果导出因 BE 或 CN 节点无法访问而失败，请使用其他 `file_name_prefix` 重新运行。

以上检查能在上述情况下发现重复使用的前缀，但不能排除所有冲突。如需确保各次导出互不影响对方的文件，请为每次导出使用不同的 `file_name_prefix`，例如包含日期或作业 ID。

如需替换已有文件，请设置 `"allow_overwrite" = "true"`，该设置也会跳过列举。此时导出只替换与其写入的文件同名的文件，之前某次导出写入的其他文件会保留，例如之前的导出写入了更多文件，或者在 `single` 为 `false` 时运行在不同的 instance 或 driver 上。读取所有以该前缀开头的文件时，会同时读到两次导出的文件。请使用新的前缀，或者先删除之前的文件。

:::warning

导出失败时会尝试删除其已写入的文件，无法删除的文件会保留。如果设置了 `"allow_overwrite" = "true"`，失败的导出可能会删除之前某次导出写入的同名文件，即使它并没有替换这些文件。

:::

以下示例将 `sales_records` 中的所有数据行导出为带表头行的单个 CSV 文件 **s3://mybucket/unload/orders_20261013_0.csv**：

```SQL
INSERT INTO 
FILES(
    "path" = "s3://mybucket/unload/",
    "file_name_prefix" = "orders_20261013_",
    "format" = "csv",
    "compression" = "uncompressed",
    "single" = "true",
    "csv.include_header" = "true",
    "aws.s3.access_key" = "xxxxxxxxxx",
    "aws.s3.secret_key" = "yyyyyyyyyy",
    "aws.s3.region" = "us-west-2"
)
SELECT * FROM sales_records;
```

再次运行同一语句会失败，因为 **orders_20261013_0.csv** 已存在。如需替换该文件，请在属性中添加 `"allow_overwrite" = "true"`。

`file_name_prefix` 和 `allow_overwrite` 只在支持它们的 BE 和 CN 节点上生效。更早版本的节点会忽略这两个属性，并以查询 ID 命名文件，因此请先升级 BE 和 CN 节点，再升级 FE 节点。

### 导出至 MinIO

用于 MinIO 导出的参数与用于 AWS S3 导出的参数不同。

```SQL
INSERT INTO 
FILES(
    "path" = "s3://huditest/unload/data3",
    "format" = "parquet",
    "compression" = "zstd",
    "single" = "true",
    "aws.s3.access_key" = "xxxxxxxxxx",
    "aws.s3.secret_key" = "yyyyyyyyyy",
    "aws.s3.region" = "us-west-2",
    "aws.s3.use_instance_profile" = "false",
    "aws.s3.enable_ssl" = "false",
    "aws.s3.enable_path_style_access" = "true",
    "aws.s3.endpoint" = "http://minio:9000"
)
SELECT * FROM sales_records;
```

### 使用 NFS 导出到本地文件

如需通过 `file://` 协议访问 NFS 中的文件，需要将同一 NAS 设备作为 NFS 挂载到每个 BE 或 CN 节点的相同目录下。

```SQL
-- 导出为 CSV 文件。
INSERT INTO FILES(
  'path' = 'file:///home/ubuntu/csvfile/',
  'format' = 'csv',
  'csv.column_separator' = ',',
  'csv.row_delimitor' = '\n'
)
SELECT * FROM sales_records;

-- 导出为 CSV 文件，并使用 enclose/escape（RFC 4180 风格）。
-- 包含逗号或双引号的字段值会被 enclose 字符包裹，内部出现的双引号
-- 会被重复转义（因为 csv.escape 与 csv.enclose 相同）。NULL 值输出为
-- \N，不进行包裹。
INSERT INTO FILES(
  'path' = 'file:///home/ubuntu/csvfile_enclosed/',
  'format' = 'csv',
  'csv.column_separator' = ',',
  'csv.row_delimiter' = '\n',
  'csv.enclose' = '"',
  'csv.escape' = '"',
  'csv.include_header' = 'true'
)
SELECT * FROM sales_records;

-- 导出为 Parquet 文件，并将 Parquet 版本设置为 1.0。
INSERT INTO FILES(
  'path' = 'file:///home/ubuntu/parquetfile/',
  'format' = 'parquet',
  'parquet.version' = '1.0'
)
SELECT * FROM sales_records;
```

:::note

设置 `csv.enclose` 后，每个非 NULL 字段值都会被 enclose 字符包裹，字段值内出现的
enclose 字符（以及当 `csv.escape` 不同时，escape 字符自身）会使用 `csv.escape` 字符
转义。NULL 值输出为 `\N`，不进行包裹。

若需要将 RFC 4180 双引号重复格式的输出（即 `csv.escape` 等于 `csv.enclose`）重新导入
到 StarRocks，请在读端只设置 `csv.enclose`，不要设置 `csv.escape`。StarRocks 的 CSV
reader 通过其 ENCLOSE 状态原生处理双引号重复。

此外，NULL 值仅在 `csv.escape` 不是反斜杠（`\`）时才能正确 roundtrip。NULL 标记
固定为 `\N`，当 `csv.escape = '\\'` 时，读端的 ESCAPE 状态会吃掉前导反斜杠，把 `\N`
解析为字面字符 `N`，而不是 NULL。需要 NULL roundtrip 的数据集请使用 `csv.escape = '"'`
（RFC 4180 双引号重复）。

:::

## 另请参阅

- 有关使用 INSERT 的更多说明，请参阅 [SQL 参考 - INSERT](../sql-reference/sql-statements/loading_unloading/INSERT.md)。
- 有关使用 FILES() 的更多说明，请参阅 [SQL 参考 - FILES()](../sql-reference/sql-functions/table-functions/files.md)。
