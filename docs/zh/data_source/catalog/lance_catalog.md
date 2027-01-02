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

配置一个 Directory Catalog，将 Warehouse 指向已有 Lance 数据集所在的目录。Connector 会发现 Warehouse 根目录和子目录中的数据集，并从 Lance 读取各表的 Schema，包括列的可空属性。以下示例中，Warehouse 根目录下的 `vectors.lance` 对应表 `datasets.vectors`。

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
| `lance.catalog.type` | Catalog 实现，默认为 `directory`。如需使用 Lance Namespace REST 服务，请设置为 `rest`。 |
| `lance.catalog.warehouse` | 必填，包含 Lance 数据集的本地绝对路径或对象存储 URI。 |
| `lance.namespace.root_database` | Warehouse 根目录下的数据集所属的 SQL 数据库别名，默认为 `default`。 |
| `lance.namespace.max_depth` | Namespace 相对于 Warehouse 根目录的最大深度。默认值为 `32`，取值范围为 `1`–`128`。 |
| `lance.namespace.max_count` | 可发现的 Namespace 数量上限，不计入 Warehouse 根目录。默认值为 `10000`，取值范围为 `1`–`100000`。 |

不支持 `table.<name>.uri`、`table.<name>.schema` 以及旧的 `database` 参数。Connector 只列出现有数据集，不创建或更新 Namespace Manifest。

使用临时 S3 凭据时，还需要设置 `aws.s3.session_token`。兼容 S3 的端点通过 `aws.s3.endpoint`、`aws.s3.enable_path_style_access` 和 `aws.s3.enable_ssl` 配置。

如需在 FE 和 BE 上使用原生凭据链，请设置 `aws.s3.use_aws_sdk_default_behavior = true`。不支持 Catalog 中显式配置的 STS 角色扮演、`aws.s3.use_instance_profile` 和 `aws.s3.use_web_identity_token_file`；这些配置会明确报错。

## 查询多级 Namespace

StarRocks 将 Warehouse 根目录下的各级目录名用 `$` 连接，作为对应 Namespace 的 SQL 数据库名。例如，`team/project/events.lance` 对应数据库 `team$project` 中的表 `events`。在 SQL 中，请用反引号括起数据库名。

```sql
SHOW DATABASES FROM lance_data;
SHOW TABLES FROM lance_data.`team$project`;
SELECT * FROM lance_data.`team$project`.events LIMIT 10;
```

StarRocks 对各级目录名分别进行 UTF-8 百分号编码，保留 ASCII 字母、数字和 `-._~`。因此，名为 `team$project` 的单级目录对应的数据库名为 `team%24project`。请使用 `SHOW DATABASES` 返回的名称。

发现 Namespace 时，Connector 会跳过目录符号链接，遇到 `.lance` 数据集时停止向下遍历。编码后的数据库名最长为 256 个字符。如果超出上述限制、两个 Namespace 的名称仅大小写不同，或名称与根数据库别名冲突，Connector 会报错。

## 使用 Lance Namespace REST Catalog

将 `lance.rest.uri` 设置为可信 Lance Namespace 服务的 HTTP 或 HTTPS 基础 URI。可选参数 `lance.rest.token` 用于指定 Bearer 令牌，不含 `Bearer ` 前缀。使用令牌时必须启用 HTTPS。FE 仅在请求 Namespace 服务时使用该令牌。请为 FE 和计算节点单独配置存储访问权限。

```sql
CREATE EXTERNAL CATALOG lance_rest
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "rest",
    "lance.rest.uri" = "https://namespace.example.org",
    "lance.rest.token" = "<bearer-token>",
    "lance.namespace.root" = "tenant",
    "lance.catalog.warehouse" = "s3://example-bucket/datasets/",
    "aws.s3.use_aws_sdk_default_behavior" = "true"
);

SHOW DATABASES FROM lance_rest;
SHOW TABLES FROM lance_rest.`team$project`;
SELECT * FROM lance_rest.`team$project`.events LIMIT 10;
```

使用 `lance.namespace.root` 选择起始 Namespace，各级名称之间用 `$` 分隔。省略该参数时从服务根目录开始发现。上例中，`tenant/team/project` 对应 SQL 数据库 `team$project`。根数据库别名和发现上限均以所选 Namespace 为基准。不支持名称本身包含 REST 分隔符 `$` 的 Namespace 和表。

服务必须支持列出 Namespace、列出表和获取表描述。数据集必须位于 `lance.catalog.warehouse` 下。StarRocks 会拒绝仅声明但未创建的表、由服务管理版本的表及包含存储选项的响应。查询使用服务返回的版本。如果服务未返回版本，则在读取 Schema 时固定数据集版本。`FOR VERSION AS OF` 和 `lance.fe.snapshot_cache.enabled` 仅支持 Directory Catalog。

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
- 列裁剪会读取投影列和谓词所需的列。
- 启用 `enable_count_star_optimization` 时，不带过滤和分组且不需要列值的 `COUNT(*)`、`COUNT(1)` 扫描使用 Lance 空投影。行数来自 Scanner，并遵循删除记录的可见性，不会用 Manifest 总行数替代。`COUNT(nullable_column)` 以及谓词、Runtime Filter 或其他表达式需要列值的扫描仍正常读取数据列。空投影不保证存储 I/O 为零。
- 支持 Arrow Large String 和 Large Binary，其类型从数据集 Schema 推断。无符号整数通过扩宽类型避免溢出：`uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)`。
- 当 `enable_decimal_v3=false` 时，Decimal Schema 必须符合 DecimalV2 的范围：最多 18 位整数和 9 位小数。超出范围的 Schema（包括 `uint64`）会在扫描前被拒绝；请使用 DecimalV3 保留其完整取值范围。
- 读取器支持标量值、日期、时间戳、列表和结构体。日期和时间戳保留 UTC 语义，包括 Unix Epoch 之前的小数时间值。不支持的 Schema 转换会导致查询失败，不会丢弃行。
- Catalog 为只读。本地文件 URI 必须在 FE 和执行扫描的 BE 上以相同路径可访问。

同一查询中对同一个表的所有引用（包括自连接）使用一致的数据集版本。如果该版本已不可用，查询会失败。默认情况下，后续查询会发现新的版本。

### 在 FE 上复用 Directory 快照

将 Catalog 属性 `lance.fe.snapshot_cache.enabled` 设为 `true`，可跨查询复用同一数据集的 Schema、位置和版本。该功能默认关闭。每次查询仍会获取表清单。各 FE 按 Catalog 隔离缓存。

距上次成功加载超过 `lance.fe.snapshot_cache.refresh_interval_sec`（默认 60 秒）后，查询可以使用缓存版本并触发异步刷新。超过 `lance.fe.snapshot_cache.ttl_sec`（默认 600 秒）后，查询必须重新加载快照。TTL 必须大于刷新间隔，建议小于数据集版本保留期。每个缓存的估算容量上限由 `lance.fe.snapshot_cache.max_bytes` 设置，默认 268435456 字节。

执行 `REFRESH EXTERNAL TABLE lance_data.datasets.vectors` 可为后续查询刷新整张表。正在运行的查询继续使用原版本。缓存生效期间，请避免在同一路径删除后重建数据集。

## 查看索引

使用 `SHOW INDEX` 查看 Lance 数据集中的逻辑索引。

```sql
SHOW INDEX FROM lance_data.datasets.vectors;
```

每行显示一个逻辑索引的名称、列和类型。`Comment` 列显示该索引的物理 Segment 数量。没有用户索引时返回空结果。要判断查询是否使用了索引，请查看执行计划。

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

## 裁剪 STRUCT 字段

如果 `profile` 是不可为 NULL 的 `STRUCT`，启用复杂类型裁剪后，以下查询只向 Lance 请求 `profile.city` 和 `profile.age` 两个字段。过滤条件仍由 StarRocks 执行。

```sql
EXPLAIN VERBOSE
SELECT p.profile.city
FROM lance_data.datasets.profiles AS p
WHERE p.profile.age >= 18;
```

查看扫描计划中的 `Pruned type` 可确认优化器保留了哪些字段。读取器按不可为 NULL 的结构体的直接子字段进行裁剪。为保留 NULL 语义和数组边界，可为 NULL 的结构体、数组以及被选中的复杂类型子字段会完整读取。

## 部署

Lance **默认关闭**。请在受支持的 Linux 主机上构建并部署启用了 Lance 的 FE 和 BE/CN 安装包：

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

如需使用自定义的 Linux 依赖安装位置，可设置 `StarRocksLance_ROOT`。设置 `--without-connector-lance` 可关闭 Lance。安装详情参见源码中的 `thirdparty/README.md`。
