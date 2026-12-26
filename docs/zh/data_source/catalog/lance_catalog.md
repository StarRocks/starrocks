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
- FE 为选定数据集版本中的每个 Fragment 生成一个 Scan Range。StarRocks 将这些 Scan Range 分配给可用的 BE 或 CN。只有一个 Fragment 时由单个节点扫描，空数据集不生成 Scan Range。
- 可通过 `EXPLAIN` 中的 `Lance fragments` 查看 Fragment 数量，再通过 Query Profile 确认实际读取数据的节点。单次表扫描使用的节点数不会超过 Fragment 数量。
- StarRocks 在解码后的行上计算 SQL 谓词，暂不支持向 Lance 下推谓词。
- 列裁剪会读取投影列和谓词所需的列。`COUNT(*)` 在存在标量列时保留一个标量列。
- 支持 Arrow Large String 和 Large Binary，其类型从数据集 Schema 推断。无符号整数通过扩宽类型避免溢出：`uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)`。
- 当 `enable_decimal_v3=false` 时，Decimal Schema 必须符合 DecimalV2 的范围：最多 18 位整数和 9 位小数。超出范围的 Schema（包括 `uint64`）会在扫描前被拒绝；请使用 DecimalV3 保留其完整取值范围。
- 读取器支持标量值、日期、时间戳和列表。日期和时间戳保留 UTC 语义，包括 Unix Epoch 之前的小数时间值。不支持的 Schema 转换会导致查询失败，不会丢弃行。
- Catalog 为只读。使用本地文件 URI 时，FE 和所有可参与扫描的 BE 或 CN 都必须能够通过相同路径访问同一份文件。

同一查询中对同一个表的所有引用（包括自连接）使用一致的数据集版本。如果该版本已不可用，查询会失败。后续查询会发现新的版本。

## 查询向量索引

使用单个近似评分函数作为排序键并指定返回行数。以下示例使用已有的 L2 索引，向量列为非空的 `ARRAY<FLOAT>` 类型，维度为 2。

```sql
SELECT id, approx_l2_distance(embedding, [1.0, 2.0]) AS score
FROM lance_data.datasets.vectors
ORDER BY score ASC LIMIT 10;
```

余弦或内积索引分别使用 `approx_cosine_similarity` 或 `approx_inner_product` 并按降序排列。查询向量必须为常量，且维度与索引向量一致。

当 `EXPLAIN` 显示 `Lance ANN` 时，每个 Scan Range 在一个索引分段中检索至多 `LIMIT + OFFSET` 个候选行。StarRocks 对候选行重新计算评分，再执行全局排序、偏移和行数限制。结果为近似值，并行度取决于索引分段数。

该优化要求只有一个匹配的索引，且各分段无重叠地覆盖所选版本的所有 Fragment。如果查询包含过滤条件、多个排序键，向量列允许空值，或索引覆盖不完整，则执行普通扫描。升级 FE 前，请先将所有计算节点的原生读取器升级到支持向量检索的版本。

### 使用 VECTOR_SEARCH

`VECTOR_SEARCH` 返回源表的全部列和计算出的 `_score` 列。源表必须是 Lance 表，且不能包含名为 `_score` 的列。可以使用外层 `ORDER BY` 指定结果的显示顺序。

```sql
SELECT v.id, v._score
FROM VECTOR_SEARCH(
    table => 'lance_data.datasets.vectors',
    vector_column => 'embedding',
    query_vector => [1.0, 2.0],
    metric => 'l2',
    top_k => 10,
    offset => 5,
    candidate_k => 40,
    options => '{"lance.nprobes":8,"lance.refine_factor":2}'
) AS v
ORDER BY v._score;
```

- 必须指定 `table`、`vector_column`、`query_vector`、`metric` 和 `top_k`。查询向量须为包含 1 到 4096 个数值的数组字面量，维度与 `ARRAY<FLOAT>` 列一致。`l2` 按欧氏距离的平方升序排列，`cosine` 和 `dot` 按相似度降序排列。
- `offset` 默认为 0，表示在全局排序后跳过的行数，最终最多返回 `top_k` 行。`candidate_k` 默认为 `top_k + offset`，且不能小于该值，表示每个索引分段最多返回的候选行数。上例中，每个分段最多返回 40 行，查询最终返回全局排名第 6 到第 15 的行。
- 可选的 JSON 字符串 `options` 仅对本次查询中的这次搜索生效。`lance.nprobes` 指定探测的分区数，`lance.refine_factor` 指定 SDK 重排候选行数的放大倍数。两者都必须为正整数，且仅在使用索引时生效。
- 指定 `filter => id > 100` 等谓词后，StarRocks 从**全局**排名前 `candidate_k` 的行中筛选，再应用偏移和行数限制。被过滤掉的候选行不会补齐。如需先筛选再排序，请指定 `prefilter => TRUE`，此时使用常规扫描。外层 `WHERE` 仅筛选函数返回的行。

## 部署

升级时，请先更新所有 BE 和 CN 的原生读取器，再升级 FE。旧版读取器会拒绝按 Fragment 拆分的 Scan Range。新版读取器仍可处理旧版 FE 下发的整表扫描。

Lance **默认关闭**。请在受支持的 Linux 主机上构建并部署启用了 Lance 的 FE 和 BE/CN 安装包：

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

如需使用自定义的 Linux 依赖安装位置，可设置 `StarRocksLance_ROOT`。设置 `--without-connector-lance` 可关闭 Lance。安装详情参见源码中的 `thirdparty/README.md`。
