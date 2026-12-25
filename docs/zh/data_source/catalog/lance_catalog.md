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
- 每次表扫描使用一个覆盖数据集全部 Fragment 的 Scan Range。尚未实现 Fragment 级并行扫描或向 Lance 下推谓词。StarRocks 在解码后的行上计算 SQL 谓词。
- 列裁剪会读取投影列和谓词所需的列。`COUNT(*)` 在存在标量列时保留一个标量列。
- 支持 Arrow Large String 和 Large Binary，其类型从数据集 Schema 推断。无符号整数通过扩宽类型避免溢出：`uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)`。
- 当 `enable_decimal_v3=false` 时，Decimal Schema 必须符合 DecimalV2 的范围：最多 18 位整数和 9 位小数。超出范围的 Schema（包括 `uint64`）会在扫描前被拒绝；请使用 DecimalV3 保留其完整取值范围。
- 读取器支持标量值、日期、时间戳和列表。日期和时间戳保留 UTC 语义，包括 Unix Epoch 之前的小数时间值。不支持的 Schema 转换会导致查询失败，不会丢弃行。
- Catalog 为只读。本地文件 URI 必须在 FE 和执行扫描的 BE 上以相同路径可访问。

## 按版本或标签查询

使用 `FOR VERSION AS OF` 指定正整数版本号或区分大小写的标签。StarRocks 从所选快照读取 Schema 和数据。以下示例分别读取版本 3 和标签 `stable` 指向的版本。

```sql
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 3;
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'stable';
```

同一条查询中，未指定版本的同一张表使用相同的最新快照，每个标签也只解析一次。您可以在同一条查询中关联同一张表的不同版本。标签或版本不存在时，查询会失败。暂不支持按时间戳或版本范围查询。

### 查询指定分支

使用 `FOR VERSION AS OF 'branch:dev'` 读取 `dev` 分支的最新快照。追加 `@3` 可读取该分支的版本 3。表名及其访问权限保持不变。

```sql
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'branch:dev';
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'branch:dev@3';
```

分支名区分大小写。Lance 标签名不能包含 `:`，分支名不能包含 `@`。分支或版本不存在时，查询会失败。每个分支有独立的版本历史，因此不同分支上的同一版本号可能对应不同的数据。

## 部署

Lance **默认关闭**。请在受支持的 Linux 主机上构建并部署启用了 Lance 的 FE 和 BE/CN 安装包：

```bash
./thirdparty/build-thirdparty.sh -j2 lance
WITH_CONNECTOR_LANCE=ON ./build.sh --fe --be
```

如需使用自定义的 Linux 依赖安装位置，可设置 `StarRocksLance_ROOT`。设置 `WITH_CONNECTOR_LANCE=OFF` 可关闭 Lance。安装详情参见源码中的 `thirdparty/README.md`。
