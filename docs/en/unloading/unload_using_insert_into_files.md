---
sidebar_position: 60
displayed_sidebar: docs
description: "From v3.2 onwards, StarRocks supports using the table function FILES() to define a writable file in remote storage."
products: [oss, enterprise]
---

# Unload data using INSERT INTO FILES

This topic describes how to unload data from StarRocks into remote storage by using INSERT INTO FILES.

From v3.2 onwards, StarRocks supports using the table function FILES() to define a writable file in remote storage. You can then combine FILES() with the INSERT statement to unload data from StarRocks to your remote storage.

Compared to other data export methods supported by StarRocks, unloading data with INSERT INTO FILES provides a more unified, easy-to-use interface. You can unload the data directly into your remote storage using the same syntax that you used to load data from it. Moreover, this method supports storing the data files in different storage paths by extracting the values of a specified column, allowing you to manage the exported data in a partitioned layout.

> **NOTE**
>
> Please note that unloading data with INSERT INTO FILES does not support directly exporting data into local file systems. However, you can export the data into local files by using NFS. See [Unload to local files using NFS](#unload-to-local-files-using-nfs).

## Preparation

The following example creates a database `unload` and a table `sales_records` as the data objects that can be used in the following tutorial. You can use your own data instead.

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

The table `sales_records` contains the transaction ID `record_id`, salesperson `seller`, store ID `store_id`, time `sales_time`, and sales amount `sales_amt` for each transaction. It is partitioned on a daily basis in accordance with `sales_time`.

You also need to prepare a remote storage system with write access. The following examples export data to the following remote storages:

- An HDFS cluster with the simple authentication method enabled.
- An AWS S3 bucket using the IAM User credential.

For more about the remote storage systems and credential methods supported by FILES(), see [SQL reference - FILES()](../sql-reference/sql-functions/table-functions/files.md).

## Unload data

INSERT INTO FILES supports unloading data into a single file or multiple files. You can further partition these data files by specifying separate storage paths for them.

When unloading data using INSERT INTO FILES, you must manually set the compression algorithm using the property `compression`. For more information on the data compression algorithm supported by FILES, see [unload_data_param](../sql-reference/sql-functions/table-functions/files.md#unload_data_param).

### Unload data into multiple files

By default,  INSERT INTO FILES unloads data into multiple data files, each with a size of 1 GB. You can configure the file size using the property `target_max_file_size` (Unit: Bytes).

The following example unloads all data rows in `sales_records` as multiple Parquet files under the path **/unload/data1/**. The size of each file is 1 KB. `path` always specifies a directory: StarRocks appends `/` to it if missing and names the files in that directory. To choose the file names, see [Name the unloaded files](#name-the-unloaded-files).

:::note

Here, setting `target_max_file_size` to 1 KB is to demonstrate unloading into multiple files with a small dataset. In production environment, you are strongly advised to set this value within the range of hundreds of MB to multiple GB.

:::

- **To S3**:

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

- **To HDFS**:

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

### Unload data into multiple files under different paths

You can also partition the data files in different storage paths by extracting the values of the specified column using the property `partition_by`.

The following example unloads all data rows in `sales_records` as multiple Parquet files under the path **/unload/partitioned/**. These files are stored in different subpaths distinguished by the values in the column `sales_time`.

- **To S3**:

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

- **To HDFS**:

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

### Unload data into a single file

To unload data into a single data file, you must specify the property `single` as `true`.

The following example unloads all data rows in `sales_records` as a single Parquet file under the path **/unload/data2/**.

- **To S3**:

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

- **To HDFS**:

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

### Name the unloaded files

By default, the names of the unloaded files start with the query ID, so every unload writes new files. To name the files yourself, set the property `file_name_prefix`. The files are then named as follows in the directory specified by `path`, or in each partition directory if `partition_by` is specified:

- If `single` is `true`: `<file_name_prefix><n>.<extension>`, for example, `orders_20261013_0.csv`.
- Otherwise: `<file_name_prefix><instance>_<driver>_<n>.<extension>`, for example, `orders_20261013_0_1_0.csv`. `<instance>` and `<driver>` are numbers that identify the writer of the file.

`file_name_prefix` can contain only letters, digits, underscores (`_`), hyphens (`-`), and periods (`.`). With `file_name_prefix`, the directories in `path` cannot contain `*`, `?`, `[`, `]`, `{`, `}`, `\`, or consecutive slashes (`//`), and the names of the `partition_by` columns cannot contain `/`.

Because these names do not contain the query ID, an unload fails before it writes any data in either of the following cases:

- Files whose names start with `file_name_prefix` already exist in the directory, or in any partition directory. Directories whose names start with the prefix do not count. The FE node lists the directories to find such files, so it needs permission to list `path`. With `partition_by`, it lists each partition directory under `path` with a separate request, so the check takes longer as partition directories accumulate. A `file://` path has to be mounted only on the BE and CN nodes, so the FE does not list it: the unload then fails only when a file that a BE or CN node writes already exists, possibly after other files are written, and files with other names are not found.
- Another unload with the same `path` and an overlapping `file_name_prefix` (one prefix starts with the other) is still running in the cluster. The Leader FE runs this check. It does not see an unload that writes to the same location through a different `path` (for example, `s3a://` instead of `s3://`, or a partition directory of this unload), an unload from another cluster, or an unload that the previous Leader FE started before a Leader FE switch.

When such an unload fails or is cancelled, it waits for its writers to stop before it returns, so that a rerun does not write files that those writers still delete. The wait lasts at most 30 seconds. A writer that has not stopped by then, for example because its BE or CN node cannot be reached, can still replace or delete the files of a rerun that have the same names. If an unload fails because a BE or CN node cannot be reached, rerun it with another `file_name_prefix`.

These checks catch a reused prefix in the cases above, but they do not rule out every collision. To make sure that unloads never touch each other's files, give each unload its own `file_name_prefix`, for example one that contains the date or a job ID.

To replace existing files instead, set `"allow_overwrite" = "true"`, which also skips the listing. The unload then replaces only the files that have the names it writes. Files of an earlier unload with other names are kept, for example when the earlier unload wrote more files, or, with `single` set to `false`, when it ran on other instances or drivers. Readers that read every file whose name starts with the prefix then read the files of both unloads. Use a new prefix, or delete the earlier files first.

:::warning

An unload that fails tries to delete the files it has written. A file that cannot be deleted is kept. With `"allow_overwrite" = "true"`, a failed unload can delete files of an earlier unload that have the same names, even if it did not replace them.

:::

The following example unloads all data rows in `sales_records` as a single CSV file with a header row, **s3://mybucket/unload/orders_20261013_0.csv**:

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

Running the same statement again fails because **orders_20261013_0.csv** already exists. To replace the file, add `"allow_overwrite" = "true"` to the properties.

`file_name_prefix` and `allow_overwrite` take effect only on BE and CN nodes that support them. A node of an earlier version ignores them and names its files with the query ID, so upgrade the BE and CN nodes before the FE nodes.

### Unload to MinIO

The parameters used for MinIO are different from those used for AWS S3.

Example:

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

### Unload to local files using NFS

To access the files in NFS via the `file://` protocol, you need to mount a NAS device as NFS under the same directory of each BE or CN node.

Example:

```SQL
-- Unload data into CSV files.
INSERT INTO FILES(
  'path' = 'file:///home/ubuntu/csvfile/',
  'format' = 'csv',
  'csv.column_separator' = ',',
  'csv.row_delimitor' = '\n'
)
SELECT * FROM sales_records;

-- Unload data into CSV files with field enclosing (RFC 4180 style).
-- Field values containing commas or quotes are wrapped with the enclose
-- character, and internal quotes are escaped by doubling (because
-- csv.escape is the same as csv.enclose). NULL values are output as \N
-- without enclosing.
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

-- Unload data into Parquet files, and set Parquet version to 1.0.
INSERT INTO FILES(
  'path' = 'file:///home/ubuntu/parquetfile/',
  'format' = 'parquet',
  'parquet.version' = '1.0'
)
SELECT * FROM sales_records;
```

:::note

When `csv.enclose` is set, every non-NULL field value is wrapped with the enclose character,
and occurrences of the enclose character (and the escape character itself, when different)
inside field values are escaped with the `csv.escape` character. NULL values are output as
`\N` without enclosing.

If you need to re-import RFC 4180-style doubled-quote output (where `csv.escape` equals
`csv.enclose`) back into StarRocks, set only `csv.enclose` on the read side and do NOT set
`csv.escape`. StarRocks' CSV reader natively handles doubled quotes via its ENCLOSE state.

Also note that NULL values round-trip cleanly **only** when `csv.escape` is not
backslash (`\`). The NULL marker `\N` is fixed, and when `csv.escape = '\\'` the reader's
ESCAPE state strips the leading backslash and reads `\N` as the literal character `N`
instead of NULL. Use `csv.escape = '"'` (RFC 4180 doubling) for datasets that need
NULL roundtrip.

:::

## See also

- For more instructions on the usage of INSERT, see [SQL reference - INSERT](../sql-reference/sql-statements/loading_unloading/INSERT.md).
- For more instructions on the usage of FILES(), see [SQL reference - FILES()](../sql-reference/sql-functions/table-functions/files.md).
