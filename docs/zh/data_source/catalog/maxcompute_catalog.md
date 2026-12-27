---
sidebar_position: 130
displayed_sidebar: docs
description: "StarRocks 从 v3.3 起支持阿里云 MaxCompute catalog，无导入直接查询 MaxCompute 数据。"
toc_max_heading_level: 4
products: [oss, enterprise, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# MaxCompute catalog

<Beta />

StarRocks 从 v3.3 开始支持阿里云 MaxCompute（以前称为 ODPS）catalog。

MaxCompute catalog 是一种 external catalog，使您可以在不导入数据的情况下查询 MaxCompute 中的数据。

通过 MaxCompute catalog，您还可以使用 [INSERT INTO](../../sql-reference/sql-statements/loading_unloading/INSERT.md) 直接转换并导入 MaxCompute 中的数据。

## 使用说明

您只能使用 MaxCompute catalog 查询 MaxCompute 中的数据。您不能使用 MaxCompute catalog 删除、删除或插入数据到您的 MaxCompute 集群中。

## 集成准备

在创建 MaxCompute catalog 之前，请确保您的 StarRocks 集群可以正常访问您的 MaxCompute 服务。

## 创建 MaxCompute catalog

### 语法

```SQL
CREATE EXTERNAL CATALOG <catalog_name>
[COMMENT <comment>]
PROPERTIES
(
    "type" = "odps",
    CatalogParams,
    ScanParams,
    CachingMetaParams
)
```

### 参数

#### catalog_name

MaxCompute catalog 的名称。命名约定如下：

- 名称可以包含字母、数字（0-9）和下划线（_）。必须以字母开头。
- 名称区分大小写，长度不能超过 1023 个字符。

#### comment

MaxCompute catalog 的描述。此参数是可选的。

#### type

数据源的类型。将值设置为 `odps`。

#### CatalogParams

关于 StarRocks 如何访问 MaxCompute 集群元数据的一组参数。

下表描述了您需要在 `CatalogParams` 中配置的参数。

| 参数                  | 必需  | 描述                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
|----------------------|-------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| odps.endpoint        | 是    | MaxCompute 服务的连接地址（即 endpoint）。您需要根据创建 MaxCompute 项目时选择的区域以及网络连接模式来配置 endpoint。有关不同区域和网络连接模式使用的 endpoint 的详细信息，请参见 [Endpoint](https://www.alibabacloud.com/help/en/maxcompute/user-guide/endpoints)。请注意，目前仅支持阿里云的两种网络连接模式，以提供最佳体验：VPC 和经典网络。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| odps.project         | 是    | 您要访问的 MaxCompute 项目的名称。如果您创建了标准模式工作区，请在配置此参数时注意生产环境和开发环境（_dev）项目名称之间的差异。您可以登录 [MaxCompute 控制台](https://account.alibabacloud.com/login/login.htm?spm=5176.12901015-2.0.0.593a525cwmiD7c)，在 **工作区** > **项目管理** 页面获取 MaxCompute 项目名称。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| odps.access.id       | 是    | 阿里云账户或 RAM 用户的 AccessKey ID。您可以进入 [AccessKey 管理](https://ram.console.aliyun.com/manage/ak) 页面获取 AccessKey ID。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| odps.access.key      | 是    | 与 AccessKey ID 匹配的 AccessKey Secret。您可以进入 [AccessKey 管理](https://ram.console.aliyun.com/manage/ak) 页面获取 AccessKey Secret。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| odps.tunnel.endpoint | 否    | Tunnel 服务的公网访问链接。如果您未配置 Tunnel endpoint，Tunnel 将自动路由到与 MaxCompute 服务所在网络匹配的 Tunnel endpoint。如果您已配置 Tunnel endpoint，将按配置使用，不会自动路由。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| odps.tunnel.quota    | 是    | 用于访问 MaxCompute 的配额名称。MaxCompute 提供两种数据传输资源：MaxCompute Tunnel 专用资源组（订阅）和存储 API（按量付费）。您可以根据资源类型执行以下操作以获取配额名称。<p/> **MaxCompute Tunnel 专用资源组**：登录 [MaxCompute 控制台](https://maxcompute.console.aliyun.com/)。在顶部导航栏中选择一个区域。在左侧导航窗格中，选择工作区 > 配额以查看可用配额。有关更多信息，请参见 [在 MaxCompute 控制台中管理计算资源配额](https://help.aliyun.com/zh/maxcompute/user-guide/manage-quotas-in-the-maxcompute-console)。<p/> **存储 API**：登录 [MaxCompute 控制台](https://maxcompute.console.aliyun.com/)。在左侧导航窗格中，选择租户 > 租户属性。在租户页面上，打开存储 API 开关。有关更多信息，请参见 [使用存储 API（按量付费）](https://help.aliyun.com/zh/maxcompute/user-guide/overview-1)。存储 API 的默认名称是 **"pay-as-you-go"**。 |

#### ScanParams

关于 StarRocks 如何访问存储在 MaxCompute 集群中的文件的一组参数。此参数集是可选的。

下表描述了您需要在 `ScanParams` 中配置的参数。

| 参数                  | 必需  | 描述                                       |
|----------------------|-------|-------------------------------------------|
| odps.split.policy    | 否    | 数据扫描时使用的分片策略。<br />有效值：`size`（按数据大小分片）和 `row_offset`（按行数分片）。默认值：`size`。<br /> |
| odps.split.row.count | 否    | 当 `odps.split.policy` 设置为 `row_offset` 时每个分片的最大行数。<br />默认值：`4 * 1024 * 1024 = 4194304`。<br />  |

#### CachingMetaParams

关于 StarRocks 如何缓存 Hive 元数据的一组参数。此参数集是可选的。

下表描述了您需要在 `CachingMetaParams` 中配置的参数。

| 参数                          | 必需  | 描述                                                                       |
|------------------------------|-------|---------------------------------------------------------------------------|
| odps.cache.table.enable      | 否    | 指定 StarRocks 是否缓存 MaxCompute 表的元数据。有效值：`true` 和 `false`。默认值：`true`。值 `true` 启用缓存，值 `false` 禁用缓存。                         |
| odps.cache.table.expire      | 否    | StarRocks 自动逐出 MaxCompute 表或分区缓存元数据的时间间隔（以秒为单位）。默认值：`86400`（24 小时）。                                                                 |
| odps.cache.table.size        | 否    | StarRocks 缓存的 MaxCompute 表元数据条目数。默认值：`1000`。      |
| odps.cache.partition.enable  | 否    | 指定 StarRocks 是否缓存 MaxCompute 表的所有分区元数据。有效值：`true` 和 `false`。默认值：`true`。值 `true` 启用缓存，值 `false` 禁用缓存。 |
| odps.cache.partition.expire  | 否    | StarRocks 自动逐出 MaxCompute 表所有分区缓存元数据的时间间隔（以秒为单位）。默认值：`86400`（24 小时）。                                                            |
| odps.cache.partition.size    | 否    | StarRocks 缓存所有分区元数据的 MaxCompute 表数量。默认值：`1000`。 |
| odps.cache.table-name.enable | 否    | 指定 StarRocks 是否缓存 MaxCompute 项目的表信息。有效值：`true` 和 `false`。默认值：`false`。值 `true` 启用缓存，值 `false` 禁用缓存。     |
| odps.cache.table-name.expire | 否    | StarRocks 自动逐出 MaxCompute 项目的表信息缓存的时间间隔（以秒为单位）。默认值：`86400`（24 小时）。                                                                  |
| odps.cache.table-name.size   | 否    | StarRocks 缓存的 MaxCompute 项目数量。默认值：`1000`。   |

### 示例

以下示例创建了一个名为 `odps_catalog` 的 MaxCompute catalog，使用 `odps_project` 作为仓库项目。

```SQL
CREATE EXTERNAL CATALOG odps_catalog 
PROPERTIES (
   "type"="odps",
   "odps.access.id"="<maxcompute_user_access_id>",
   "odps.access.key"="<maxcompute_user_access_key>",
   "odps.endpoint"="<maxcompute_server_endpoint>",
   "odps.project"="odps_project"
);
```

## 查看 MaxCompute catalog

您可以使用 [SHOW CATALOGS](../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md)
查询当前 StarRocks 集群中的所有 catalog：

```SQL
SHOW CATALOGS;
```

您还可以使用 [SHOW CREATE CATALOG](../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) 查询 external catalog 的创建语句。以下示例查询名为 `odps_catalog` 的 MaxCompute catalog 的创建语句：

```SQL
SHOW CREATE CATALOG odps_catalog;
```

## 删除 MaxCompute catalog

您可以使用 [DROP CATALOG](../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) 删除 external catalog。

以下示例删除了一个名为 `odps_catalog` 的 MaxCompute catalog：

```SQL
DROP CATALOG odps_catalog;
```

## 查看 MaxCompute 表的 schema

您可以使用以下语法之一查看 MaxCompute 表的 schema：

- 查看 schema

  ```SQL
  DESC[RIBE] <catalog_name>.<database_name>.<table_name>;
  ```

- 从 CREATE 语句中查看 schema 和位置

  ```SQL
  SHOW CREATE TABLE <catalog_name>.<database_name>.<table_name>;
  ```

## 查询 MaxCompute 表

1. 使用 [SHOW DATABASES](../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) 查看 MaxCompute 集群中的数据库：

   ```SQL
   SHOW DATABASES FROM <catalog_name>;
   ```

2. 使用 [SET CATALOG](../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) 在当前会话中切换到目标 catalog：

   ```SQL
   SET CATALOG <catalog_name>;
   ```

   然后，使用 [USE](../../sql-reference/sql-statements/Database/USE.md) 指定当前会话中的活动数据库：

   ```SQL
   USE <db_name>;
   ```

   或者，您可以使用 [USE](../../sql-reference/sql-statements/Database/USE.md) 直接指定目标 catalog 中的活动数据库：

   ```SQL
   USE <catalog_name>.<db_name>;
   ```

3. 使用 [SELECT](../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) 查询指定数据库中的目标表：

   ```SQL
   SELECT count(*) FROM <table_name> LIMIT 10;
   ```

### 选择 MaxCompute 读取器

StarRocks 默认使用原生读取器。FE 使用 MaxCompute Java SDK 划分数据分片，BE 或 CN 直接从 MaxCompute Tunnel 读取经过 ZSTD 压缩的 Arrow 数据。原生读取器支持 `size` 和 `row_offset` 两种分片策略。

滚动升级时，请先升级所有 BE 和 CN，再升级 FE。执行 `EXPLAIN`，在扫描节点查看 `ODPS READER: NATIVE` 或 `ODPS READER: JNI`，即可确认查询使用的读取器。

```SQL
EXPLAIN SELECT * FROM <table_name>;
```

如需在当前会话中使用 JNI 读取器，请将 [enable_odps_jni_reader](../../sql-reference/System_variable.md#enable_odps_jni_reader) 设为 `true`。设回 `false` 即可恢复使用原生读取器。

```SQL
SET enable_odps_jni_reader = true;
```

#### 字典编码

使用原生读取器时，StarRocks 默认请求启用扩展 Arrow IPC。MaxCompute Tunnel 决定是否返回字典编码列。将 [enable_odps_dict_encoding](../../sql-reference/System_variable.md#enable_odps_dict_encoding) 设为 `false` 可关闭扩展 Arrow IPC 协商，仍使用原生读取器。

```SQL
SET enable_odps_jni_reader = false;
SET enable_odps_dict_encoding = false;
```

#### 原生读取器的 Query Profile

| 指标 | 含义 |
| --- | --- |
| `OdpsExtendedIpcSplits` | 实际使用扩展 Arrow IPC 的分片数。 |
| `OdpsDictionaryBatches` | 包含至少一个字典编码列（包括嵌套列）的 Arrow 数据批次数。 |
| `OdpsPeakArrowPoolBytes` | 扫描器 Arrow 内存池的峰值字节数，不含输出 Chunk。进程常驻内存（RSS）需单独查看。 |
| `OdpsHttpRetries` | 各分片的 HTTP 重试次数之和，不计每个分片的首次请求。 |
| `OdpsServerProcessingSamples` | Tunnel 返回的有效服务端处理时长样本数。 |
| `OdpsRateLimitSamples` | Tunnel 返回的有效限流时长样本数。 |

两项样本数均计入显式零值，忽略缺失或无效的值。只有存在有效样本时，Query Profile 才显示对应的耗时。

#### 数据类型注意事项

- 读取映射为 StarRocks `DECIMAL` 的列时，原生读取器要求启用 [Fast DECIMAL](../../sql-reference/data-types/numeric/DECIMAL.md)（默认值为 `enable_decimal_v3 = true`）。
- 两种读取器均使用会话时区（`time_zone`）转换 MaxCompute 的 `DATETIME` 和 `TIMESTAMP` 值。滚动升级期间，旧版 FE 规划的查询仍使用各 BE 或 CN 的 JVM 默认时区。所有 FE 升级完成前，请确保各执行节点的 JVM 默认时区一致。
- 两种读取器返回的 `MAP` 元素顺序可能不同。对于重复的键，原生读取器保留最后一个值。如果两个不同的时间戳键转换为相同的 StarRocks `DATETIME` 值，查询会失败。例如，两个键可能仅在微秒以下的精度上有差异。

## 从 MaxCompute 导入数据

假设您的 StarRocks 集群中有一个名为 `olap_tbl` 的 OLAP 表，并且您的 MaxCompute 集群中有一个名为 `mc_table` 的表。您可以将 MaxCompute 表 `mc_table` 中的数据转换并导入到 StarRocks 表 `olap_tbl` 中，如下所示：

```SQL
INSERT INTO default_catalog.olap_db.olap_tbl SELECT * FROM mc_table;
```

## 数据类型映射

MaxCompute catalog 将 MaxCompute 数据类型映射到 StarRocks 数据类型。下表显示了 MaxCompute 数据类型与 StarRocks 数据类型之间的映射。

| MaxCompute 数据类型  | StarRocks 数据类型 |
|-----------------------|---------------------|
| BOOLEAN               | BOOLEAN             |
| TINYINT               | TINYINT             |
| SMALLINT              | SMALLINT            |
| INT                   | INT                 |
| BIGINT                | BIGINT              |
| FLOAT                 | FLOAT               |
| DOUBLE                | DOUBLE              |
| DECIMAL(p, s)         | DECIMAL(p, s)       |
| STRING                | VARCHAR(1073741824) |
| VARCHAR(n)            | VARCHAR(n)          |
| CHAR(n)               | CHAR(n)             |
| JSON                  | VARCHAR(1073741824) |
| BINARY                | VARBINARY           |
| DATE                  | DATE                |
| DATETIME              | DATETIME            |
| TIMESTAMP             | DATETIME            |
| ARRAY                 | ARRAY               |
| MAP                   | MAP                 |
| STRUCT                | STRUCT              |

:::note

由于 StarRocks 中的类型转换，TIMESTAMP 类型会丢失精度。

:::

## 收集 CBO 统计信息

在当前版本中，MaxCompute catalog 无法自动收集 MaxCompute 表的 CBO 统计信息，因此优化器可能无法生成最佳查询计划。因此，手动扫描 MaxCompute 表的 CBO 统计信息并将其导入 StarRocks 可以有效加快查询速度。

假设您的 MaxCompute 集群中有一个名为 `mc_table` 的 MaxCompute 表。您可以使用 [ANALYZE TABLE](../../sql-reference/sql-statements/cbo_stats/ANALYZE_TABLE.md) 创建一个手动收集任务来收集 CBO 统计信息：

```SQL
ANALYZE TABLE mc_table;
```

## 手动更新元数据缓存

默认情况下，StarRocks 缓存 MaxCompute 的元数据以提高查询性能。因此，在对 MaxCompute 表进行 schema 变更或其他更新后，您可以使用 [REFRESH EXTERNAL TABLE](../../sql-reference/sql-statements/table_bucket_part_index/REFRESH_EXTERNAL_TABLE.md) 手动更新表的元数据，从而确保 StarRocks 能够及时获取最新的元数据：

```SQL
REFRESH EXTERNAL TABLE <table_name> [PARTITION ('partition_name', ...)]
```