---
sidebar_position: 160
displayed_sidebar: docs
description: 通过只读外部 Catalog 和 Catalog 级对象存储凭据查询 Lance 数据集。
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# Lance catalog

<Experimental />

Lance Catalog 支持使用 SQL 查询现有的 Lance 数据集，当前仅支持只读访问和 Linux（x86_64/ARM64），不支持 macOS/Darwin。FE 元数据 SDK 要求 glibc 2.28 或更高版本。使用 CentOS 7 预编译包时，BE/CN 原生读取器要求 glibc 2.17 或更高版本。

## 创建 Catalog

配置一个 Directory Catalog，将 Warehouse 指向已有 Lance 数据集所在的目录。Connector 会发现 Warehouse 下的直接子数据集，并从 Lance 格式读取各表的 Schema，包括列的可空属性。例如，以下 Warehouse 中的 `vectors.lance` 对应表 `vectors`：

```sql
CREATE EXTERNAL CATALOG lance_data
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "directory",
    "lance.catalog.warehouse" = "s3://example-bucket/datasets/",
    "lance.namespace.root_database" = "datasets",
    "aws.s3.access_key" = "<access-key>",
    "aws.s3.secret_key" = "<secret-key>",
    "aws.s3.region" = "us-east-1"
);

SHOW TABLES FROM lance_data.datasets;
SELECT id FROM lance_data.datasets.vectors WHERE id > 10 LIMIT 20;
```

| 参数 | 说明 |
| --- | --- |
| `lance.catalog.type` | Catalog 实现，默认为 `directory`。`rest` 预留用于后续支持，目前会被拒绝。 |
| `lance.catalog.warehouse` | 必填，包含 Lance 数据集的本地绝对路径或对象存储 URI。 |
| `lance.namespace.root_database` | Warehouse 根目录映射到的 SQL 数据库名称，默认为 `default`。该名称是别名，不是子目录。 |

不支持 `table.<name>.uri`、`table.<name>.schema` 以及旧的 `database` 参数。当前 Directory 实现不暴露嵌套 Namespace。Connector 只列出现有数据集，不创建或更新 Namespace Manifest。

使用临时 S3 凭据时，还需要设置 `aws.s3.session_token`。兼容 S3 的端点通过 `aws.s3.endpoint`、`aws.s3.enable_path_style_access` 和 `aws.s3.enable_ssl` 配置。

如需在 FE 和 BE 上使用原生凭据链，请设置 `aws.s3.use_aws_sdk_default_behavior = true`。不支持 Catalog 中显式配置的 STS 角色扮演、`aws.s3.use_instance_profile` 和 `aws.s3.use_web_identity_token_file`；这些配置会明确报错。

## Azure Data Lake Storage Gen2

使用包含存储账户信息的数据集 URI，以及具有读取和列出数据集文件权限的 SAS Token：

```sql
CREATE EXTERNAL CATALOG lance_azure
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "directory",
    "lance.catalog.warehouse" = "abfss://data@exampleaccount.dfs.core.windows.net/datasets/",
    "lance.namespace.root_database" = "datasets",
    "azure.adls2.storage_account" = "exampleaccount",
    "azure.adls2.sas_token" = "<sas-token>"
);

SELECT id, count(*)
FROM lance_azure.datasets.events
GROUP BY id;
```

也支持 Azure Shared Key、标准 ADLS2 Managed Identity 和 ADLS2 Service Principal 凭据。FE 和 BE 主机都必须能够访问存储；使用 Managed Identity 时，两端主机都必须具备该身份。Service Principal 认证目前要求使用 Azure 公有云登录地址。不支持 Workload Identity Token 文件、自定义 Azure 存储端点，以及使用 Catalog 凭据但未包含账户信息的 `az://` URI。不支持或不匹配的配置会报错，不会静默丢弃 Catalog 凭据。

SAS Token 和临时 S3 凭据属于静态 Catalog 配置，Connector 不会从远程凭据服务获取或刷新它们。请在发起新查询前替换即将过期的凭据。不要将凭据放入 SQL 谓词或数据集 URI 的查询参数中。

## 查询行为和限制

- 在 Warehouse 中放置多个 Lance 数据集，即可执行 Join、聚合、过滤和投影。Schema 在解析表时读取，不需要在 Catalog 参数中维护。
- 每次表扫描使用一个覆盖数据集全部 Fragment 的 Scan Range。
- 列裁剪会读取投影列和谓词所需的列。`COUNT(*)` 在存在标量列时保留一个标量列。
- 支持 Arrow Large String 和 Large Binary，其类型从数据集 Schema 推断。无符号整数通过扩宽类型避免溢出：`uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)`。
- 当 `enable_decimal_v3=false` 时，Decimal Schema 必须符合 DecimalV2 的范围：最多 18 位整数和 9 位小数。超出范围的 Schema（包括 `uint64`）会在扫描前被拒绝；请使用 DecimalV3 保留其完整取值范围。
- 读取器支持标量值、日期、时间戳和列表。日期和时间戳保留 UTC 语义，包括 Unix Epoch 之前的小数时间值。不支持的 Schema 转换会导致查询失败，不会丢弃行。
- Catalog 为只读。本地文件 URI 必须在 FE 和执行扫描的 BE 上以相同路径可访问。

同一查询中对同一个表的所有引用（包括自连接）使用一致的数据集版本。如果该版本已不可用，查询会失败。后续查询会发现新的版本。

### 谓词下推

查询固定版本的数据集时，StarRocks 可以请求 Lance 在解码前过滤行。例如，在 `WHERE id > 10 AND label LIKE 'a%'` 中，如果 `id` 为 `INT` 类型，Lance 可以执行 `id > 10`。StarRocks 会在应用 `LIMIT` 前对返回的行重新检查两个条件。

可下推的谓词包括顶层标量列的 `IS NULL` 和 `IS NOT NULL`、与同类型布尔或整数常量的比较，以及最多包含 256 个这类常量的 `IN` 或 `NOT IN`。为兼容扩宽后的无符号整数字段，`SMALLINT`、`INT` 和 `BIGINT` 对应的常量范围分别为 0–255、0–65535 和 0–4294967295。字符串比较等其他表达式由 StarRocks 执行。

当 FE 发送过滤条件时，`EXPLAIN VERBOSE` 显示 `LANCE FILTER: requested`。原生过滤需要 StarRocksLance 0.1.4。使用 0.1.2 时，BE 在解码后计算完整谓词。

### Join 运行时过滤

启用 `enable_join_runtime_filter_push_down` 后，BE 打开已固定数据集版本的 Lance 扫描时，可以将此时已就绪的 Join 过滤条件与 FE 下发的谓词合并。BE 不等待尚未到达的过滤条件。扫描已下推行数限制时，跳过此优化。

布尔列和整数列上较小的精确值集合可以转换为 `IN` 条件。对于广播和复制 Join，完整的位图过滤器可提供精确值，Bloom Filter 仅提供整数上下界。上文的常量范围限制同样适用。即使原生 Reader 无法应用这些条件，StarRocks 仍会执行原始谓词和 Join 运行时过滤。

## 部署

Lance **默认关闭**。请在受支持的 Linux 主机上构建并部署启用了 Lance 的 FE 和 BE/CN 安装包：

```bash
./thirdparty/build-thirdparty.sh -j2 lance
WITH_CONNECTOR_LANCE=ON ./build.sh --fe --be
```

如需使用自定义的 Linux 依赖安装位置，可设置 `StarRocksLance_ROOT`。设置 `WITH_CONNECTOR_LANCE=OFF` 可关闭 Lance。安装详情参见源码中的 `thirdparty/README.md`。
